import type { SQLiteConnection } from './driver/types.js'
import { SirannonError } from './errors.js'
import type { ExecutionDeadline } from './execution-deadline.js'
import { tokenizeSql } from './live/sql-tokens.js'
import type { QueryFailureMeasure, QueryOutcomeMeasure } from './metrics/collector.js'
import {
  batchWriteOutcome,
  columnReadOutcome,
  failedStatementOutcome,
  readOutcome,
  writeOutcome,
} from './metrics/outcomes.js'
import { queryWithColumnsMetered, readLimitsFrom } from './query-columns.js'
import { execute, executeBatch, queryMetered, queryOne, withoutRowCounts } from './query-executor.js'
import { followExpiryRules, type MigrationExpiryRules } from './row-expiry/expiry-rules.js'
import { withoutLeadingComments } from './sql-statement-start.js'
import type { ExecuteResult, Params, QueryWithColumnsResult, TransactionColumnReadOptions } from './types.js'
import { runTransactionStatement, runWriterTransaction, type WriterTransactionRunner } from './writer-transaction.js'

/**
 * Receives each statement that a transaction executes, so that Sirannon can fire its query hooks and report its metrics.
 *
 * @internal
 */
export interface StatementMeter {
  /** Executes one statement through `op`, with `params` as its bound values, and reports the outcome that `measure` or `measureFailure` returns. */
  track<T>(
    sql: string,
    op: () => Promise<T>,
    measure: QueryOutcomeMeasure<T>,
    measureFailure: QueryFailureMeasure,
    params?: Params,
  ): Promise<T>
}

const INSERTING_STATEMENT_RE = /^(?:insert|replace)\b/i
const COMMON_TABLE_PREFIX_RE = /^with\b/i
const STATEMENT_VERBS = new Set(['select', 'insert', 'replace', 'update', 'delete', 'values'])
const LAST_INSERT_ROWID_SQL = 'SELECT last_insert_rowid() AS id'

function insertsRows(sql: string): boolean {
  const statement = withoutLeadingComments(sql)
  if (INSERTING_STATEMENT_RE.test(statement)) return true
  if (!COMMON_TABLE_PREFIX_RE.test(statement)) return false
  const verb = tokenizeSql(statement).find(
    token => token.depth === 0 && token.kind === 'word' && !token.quoted && STATEMENT_VERBS.has(token.lower),
  )
  return verb?.lower === 'insert' || verb?.lower === 'replace'
}

function transactionClosed(): SirannonError {
  return new SirannonError(
    'This transaction has ended, so it executes no further statements; execute them in a new transaction',
    'TRANSACTION_CLOSED',
  )
}

/**
 * Executes statements inside one transaction; Sirannon passes it to the function that you give {@link Database.transaction}.
 *
 * Once that function returns or throws, the transaction refuses every further call with `TRANSACTION_CLOSED`.
 *
 * @public
 */
export class Transaction {
  private _lastInsertRowId: number | bigint = 0
  private meter: StatementMeter | null = null
  private deadline: ExecutionDeadline | null = null
  private migrationRules: MigrationExpiryRules | null = null
  private ended = false
  private abandoned = false

  constructor(private readonly conn: SQLiteConnection) {}

  /**
   * Executes a read inside this transaction.
   *
   * @param sql - The statement to execute.
   * @param params - The values to bind to the statement, named or positional.
   * @returns The rows that the statement returns.
   * @throws A `SirannonError` with code `TRANSACTION_CLOSED` once the transaction has ended.
   */
  async query<T = Record<string, unknown>>(sql: string, params?: Params): Promise<T[]> {
    this.assertOpen()
    const deadline = this.deadline
    const statement =
      deadline === null || deadline.remainingMs() === undefined
        ? () => queryMetered<T>(this.conn, sql, params)
        : () => deadline.run(timeLimitMs => queryMetered<T>(this.conn, sql, params, undefined, timeLimitMs))
    const read = () => this.inTurn(sql, statement)
    const metered = this.meter
      ? await this.meter.track(sql, read, readOutcome, failedStatementOutcome, params)
      : await read()
    await this.recordInsertedRowId(sql)
    return metered.value
  }

  /**
   * Executes a statement inside this transaction and returns the name, declared type, and source of each result
   * column, with each row as an array of its values in column order.
   *
   * The statement sees every uncommitted write of this transaction, and it can be a write that returns rows, such as
   * `INSERT ... RETURNING id`. With a limit, Sirannon reads one row at a time and stops after `maxRows` rows, or before
   * the first row that would take the values past `maxBytes`, so that a large result costs no more memory than the
   * rows that the call returns. A limit leaves rows out of the answer only, so a write that returns rows still makes
   * every change.
   * The call fires the same query hooks and metrics as {@link Transaction.query}, and the time limit of the
   * {@link Database.transaction} call governs how long it can take.
   *
   * @param sql - The statement to execute.
   * @param params - The values to bind to the statement, named or positional.
   * @param options - The `maxRows` and `maxBytes` limits.
   * @returns The columns, the rows, and `truncated`, which names the limit that stopped the read or is `null` when the
   * read returned every row.
   * @throws A `SirannonError` with `TRANSACTION_CLOSED` once the transaction has ended, with `INVALID_READ_LIMIT` when a
   * limit is not a non-negative safe integer, and with `COLUMN_DETAILS_UNSUPPORTED` when the driver's `columnDetails`
   * capability is false.
   */
  async queryWithColumns(
    sql: string,
    params?: Params,
    options?: TransactionColumnReadOptions,
  ): Promise<QueryWithColumnsResult> {
    this.assertOpen()
    const limits = readLimitsFrom(options, false)
    const deadline = this.deadline
    const statement =
      deadline === null || deadline.remainingMs() === undefined
        ? () => queryWithColumnsMetered(this.conn, sql, params, limits)
        : () =>
            deadline.run(timeLimitMs => queryWithColumnsMetered(this.conn, sql, params, limits, undefined, timeLimitMs))
    const read = () => this.inTurn(sql, statement)
    const metered = this.meter
      ? await this.meter.track(sql, read, columnReadOutcome, failedStatementOutcome, params)
      : await read()
    await this.recordInsertedRowId(sql)
    return metered.value
  }

  /**
   * Executes one statement of this transaction on `apply`, for a subclass that checks each statement's effects. The
   * transaction calls it after every earlier statement of the transaction has settled.
   *
   * @param _sql - The statement that `apply` executes.
   * @param apply - The call that executes the statement.
   * @returns What `apply` returns.
   * @internal
   */
  protected aroundStatement<T>(_sql: string, apply: () => Promise<T>): Promise<T> {
    return apply()
  }

  /**
   * Executes one batch of this transaction on `apply`, for a subclass that checks the effects of a whole batch. The
   * transaction calls it once every earlier statement of the transaction settles.
   *
   * @param _sql - The statement that `apply` executes for each parameter set.
   * @param apply - The call that executes the batch.
   * @returns What `apply` returns.
   * @internal
   */
  protected aroundBatch<T>(_sql: string, apply: () => Promise<T>): Promise<T> {
    return apply()
  }

  private followRules<T>(sql: string, apply: () => Promise<T>): Promise<T> {
    return this.migrationRules?.follow(sql, apply) ?? followExpiryRules(this.conn, sql, apply)
  }

  private inTurn<T>(sql: string, apply: () => Promise<T>): Promise<T> {
    return this.inOrder(() => this.aroundStatement(sql, apply))
  }

  private inOrder<T>(work: () => Promise<T>): Promise<T> {
    return runTransactionStatement(this.conn, () => {
      if (this.abandoned) return Promise.reject(transactionClosed())
      return work()
    })
  }

  private async recordInsertedRowId(sql: string): Promise<void> {
    if (!insertsRows(sql)) return
    const row = await this.inOrder(() => queryOne<{ id: number | bigint }>(this.conn, LAST_INSERT_ROWID_SQL))
    if (row !== undefined) this._lastInsertRowId = row.id
  }

  /**
   * Executes one write inside this transaction.
   *
   * @param sql - The statement to execute.
   * @param params - The values to bind to the statement, named or positional.
   * @returns The number of rows that the statement changed, and the row id of the last inserted row.
   * @throws A `SirannonError` with code `TRANSACTION_CLOSED` once the transaction has ended.
   */
  async execute(sql: string, params?: Params): Promise<ExecuteResult> {
    this.assertOpen()
    const deadline = this.deadline
    const statement =
      deadline === null || deadline.remainingMs() === undefined
        ? () => execute(this.conn, sql, params)
        : () => deadline.run(timeLimitMs => execute(this.conn, sql, params, false, timeLimitMs))
    const write = () => this.inTurn(sql, () => this.followRules(sql, statement))
    const result = this.meter
      ? await this.meter.track(sql, write, writeOutcome, failedStatementOutcome, params)
      : await write()
    this._lastInsertRowId = result.lastInsertRowId
    return withoutRowCounts(result)
  }

  /**
   * Executes one statement once for each parameter set, inside this transaction.
   *
   * @param sql - The statement to execute for each parameter set.
   * @param paramsBatch - One parameter set for each execution.
   * @returns One result per parameter set, in order.
   * @throws A `SirannonError` with code `TRANSACTION_CLOSED` once the transaction has ended.
   */
  executeBatch(sql: string, paramsBatch: Params[]): Promise<ExecuteResult[]> {
    return this.executeCheckedBatch(sql, paramsBatch)
  }

  /**
   * Executes a batch and lets the replicated transaction check which rows each execution changed.
   *
   * @param sql - The statement to execute.
   * @param paramsBatch - The parameters for each execution, in order.
   * @param check - The callback that executes one statement and checks its effects.
   * @returns One result for each set of parameters.
   * @internal
   */
  protected async executeCheckedBatch(
    sql: string,
    paramsBatch: Params[],
    check?: <T>(apply: () => Promise<T>) => Promise<T>,
  ): Promise<ExecuteResult[]> {
    this.assertOpen()
    const deadline = this.deadline
    const statements =
      deadline === null || deadline.remainingMs() === undefined
        ? () => executeBatch(this.conn, sql, paramsBatch, undefined, check)
        : () => deadline.run(timeLimitMs => executeBatch(this.conn, sql, paramsBatch, timeLimitMs, check))
    const write = () =>
      this.inOrder(() =>
        paramsBatch?.length === 0 ? statements() : this.aroundBatch(sql, () => this.followRules(sql, statements)),
      )
    const results = this.meter
      ? await this.meter.track(sql, write, batchWriteOutcome, failedStatementOutcome)
      : await write()
    if (results.length > 0) {
      this._lastInsertRowId = results[results.length - 1].lastInsertRowId
    }
    return results.map(withoutRowCounts)
  }

  /**
   * The receiver of each statement that this transaction executes, which a handle that joins this transaction reports
   * to as well.
   *
   * @internal
   */
  protected get statementMeter(): StatementMeter | null {
    return this.meter
  }

  /**
   * The row id that SQLite assigned to the last row that this transaction inserted.
   */
  get lastInsertRowId(): number | bigint {
    return this._lastInsertRowId
  }

  /**
   * Reports every statement that this transaction executes to `meter`, and returns this transaction.
   *
   * @param meter - The receiver of each statement, or `null` to report nothing.
   * @returns This transaction.
   * @internal
   */
  withMeter(meter: StatementMeter | null): this {
    this.meter = meter
    return this
  }

  /**
   * Gives every statement that this transaction executes the time that `deadline` leaves, and returns this
   * transaction.
   *
   * @param deadline - The deadline of the transaction, or `null` for no limit.
   * @returns This transaction.
   * @internal
   */
  withDeadline(deadline: ExecutionDeadline | null): this {
    this.deadline = deadline
    return this
  }

  /**
   * Has the expiry rules follow the statements of this transaction as `rules` sets out, and returns this transaction.
   *
   * @param rules - The rules of the migration step that this transaction executes, or `null` outside a migration.
   * @returns This transaction.
   * @internal
   */
  withMigrationRules(rules: MigrationExpiryRules | null): this {
    this.migrationRules = rules
    return this
  }

  /**
   * Ends this transaction, so that a handle that the caller's function leaks refuses every later call with `TRANSACTION_CLOSED`.
   *
   * @internal
   */
  end(): void {
    this.ended = true
  }

  /**
   * Ends this transaction after its function failed, so that every statement of this handle that still waits for
   * its turn refuses to execute with `TRANSACTION_CLOSED` and never runs after the rollback.
   *
   * @internal
   */
  abandon(): void {
    this.abandoned = true
    this.ended = true
  }

  /**
   * Refuses the call once this transaction has ended, so that a subclass can check the transaction before the
   * subclass executes any statement.
   *
   * @throws A `SirannonError` with code `TRANSACTION_CLOSED` once the transaction has ended.
   * @internal
   */
  protected assertOpen(): void {
    if (this.ended) throw transactionClosed()
  }

  /** @internal */
  static async run<T>(
    conn: SQLiteConnection,
    fn: (tx: Transaction) => Promise<T>,
    meter: StatementMeter | null = null,
    runInTransaction: WriterTransactionRunner = runWriterTransaction,
    deadline: ExecutionDeadline | null = null,
  ): Promise<T> {
    return runInTransaction(conn, txConn =>
      callWithTransaction(new Transaction(txConn).withMeter(meter).withDeadline(deadline), async tx => {
        const value = await fn(tx)
        deadline?.remainingMs()
        return value
      }),
    )
  }
}

/**
 * Calls `fn` with `tx` and ends `tx` once `fn` settles, abandoning it when `fn` throws, so that a statement of `tx`
 * that still waits for its turn never executes after the rollback.
 *
 * @param tx - The transaction handle that `fn` receives.
 * @param fn - The function that executes statements on `tx`.
 * @returns What `fn` returns.
 * @internal
 */
export async function callWithTransaction<H extends Transaction, T>(tx: H, fn: (tx: H) => Promise<T>): Promise<T> {
  try {
    return await fn(tx)
  } catch (error) {
    tx.abandon()
    throw error
  } finally {
    tx.end()
  }
}
