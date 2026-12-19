import type { SQLiteConnection } from '../../core/driver/types.js'
import { ExecutionDeadline } from '../../core/execution-deadline.js'
import { Transaction } from '../../core/transaction.js'
import type { ExecuteResult, Params, QueryWithColumnsResult, TransactionColumnReadOptions } from '../../core/types.js'
import { ReplicationError } from '../errors.js'
import { type ReplicatedSchemaChange, replicatedSchemaChangeOf } from './schema-statement.js'
import { joinedWorkAhead } from './transaction-context.js'

const SCHEMA_CHANGE_THROUGH_QUERY_MESSAGE =
  'A schema change inside a replication transaction executes through execute, which records it for the replicas, so query and queryWithColumns refuse it'

/**
 * Holds the call through which {@link ReplicationTransaction} hands each schema change to `LocalExecutor`, which runs
 * the change and logs it for replicas inside the same transaction, so that SQLite rolls both back if the caller's
 * callback throws.
 */
export interface ReplicationTransactionHooks {
  needsCaptureCheck?: () => boolean
  checkStatement?<T>(sql: string, execute: () => Promise<T>): Promise<T>
  runSchemaChange(
    planned: ReplicatedSchemaChange,
    execute: (statement: string) => Promise<ExecuteResult>,
  ): Promise<ExecuteResult>
}

/**
 * Gives the callback of `ReplicationEngine.transaction(fn)` a {@link Transaction} that records DDL for replication.
 *
 * `execute` throws a `ReplicationError` for a schema change that replicas cannot replay, before SQLite runs it, and
 * hands every schema change on the replication allowlist to the `runSchemaChange` hook, which runs it and logs it
 * inside the same transaction. `executeBatch`, `query`, and `queryWithColumns` throw a `ReplicationError` for any
 * schema change. Each statement waits for the writes that joined this transaction through the database before it,
 * so that a joined write that rolls back its savepoint leaves the statements of this handle in place.
 *
 * A nested `transaction(fn)` callback runs inside a savepoint, and SQLite rolls that savepoint back when the callback
 * throws. When code inside the nested callback sends a statement through this outer handle, the statement executes
 * inside that savepoint, so the rollback undoes it too. Send the statements of a nested callback through the handle
 * that the nested callback receives. When the outer callback sends a statement through this handle while a nested
 * callback is still open, the statement waits until the nested callback finishes, so a nested callback that awaits
 * that statement never returns.
 *
 * Because the class extends `Transaction`, it keeps the private
 * `_lastInsertRowId` field that TypeScript compares structurally, so a
 * callback typed as `(tx: Transaction) => Promise<T>` accepts it.
 */
export class ReplicationTransaction extends Transaction {
  constructor(
    txConn: SQLiteConnection,
    private readonly hooks: ReplicationTransactionHooks,
    readonly executionDeadline = new ExecutionDeadline(undefined),
  ) {
    super(txConn)
    this.withDeadline(executionDeadline)
  }

  async execute(sql: string, params?: Params): Promise<ExecuteResult> {
    this.assertOpen()
    const planned = replicatedSchemaChangeOf(sql)
    return this.afterJoinedWork(() =>
      planned === null
        ? super.execute(sql, params)
        : this.hooks.runSchemaChange(planned, statement => super.execute(statement, params)),
    )
  }

  nested(conn: SQLiteConnection, deadline = this.executionDeadline): ReplicationTransaction {
    this.assertOpen()
    return new ReplicationTransaction(conn, this.hooks, deadline).withMeter(this.statementMeter)
  }

  async query<T = Record<string, unknown>>(sql: string, params?: Params): Promise<T[]> {
    this.assertOpen()
    this.refuseSchemaChange(sql)
    return this.afterJoinedWork(() => super.query<T>(sql, params))
  }

  async queryWithColumns(
    sql: string,
    params?: Params,
    options?: TransactionColumnReadOptions,
  ): Promise<QueryWithColumnsResult> {
    this.assertOpen()
    this.refuseSchemaChange(sql)
    return this.afterJoinedWork(() => super.queryWithColumns(sql, params, options))
  }

  protected aroundStatement<T>(sql: string, apply: () => Promise<T>): Promise<T> {
    return this.check(sql, apply)
  }

  /**
   * Executes one statement of this transaction through `apply` and checks that the change log recorded every row
   * that the statement changed, so that a write concern above `local` fails for a transaction whose changes the log
   * missed.
   *
   * @param sql - The statement that `apply` executes.
   * @param apply - The call that executes the statement on this transaction's connection.
   * @returns What `apply` returns.
   * @internal
   */
  check<T>(sql: string, apply: () => Promise<T>): Promise<T> {
    return this.hooks.checkStatement ? this.hooks.checkStatement(sql, apply) : apply()
  }

  async executeBatch(sql: string, paramsBatch: Params[]): Promise<ExecuteResult[]> {
    this.assertOpen()
    if (replicatedSchemaChangeOf(sql) !== null) {
      throw new ReplicationError('DDL statements are not allowed via executeBatch inside a replication transaction')
    }
    return this.afterJoinedWork(() =>
      this.hooks.needsCaptureCheck?.()
        ? this.executeCheckedBatch(sql, paramsBatch, apply => this.check(sql, apply))
        : super.executeBatch(sql, paramsBatch),
    )
  }

  private refuseSchemaChange(sql: string): void {
    if (replicatedSchemaChangeOf(sql) !== null) throw new ReplicationError(SCHEMA_CHANGE_THROUGH_QUERY_MESSAGE)
  }

  private afterJoinedWork<T>(run: () => Promise<T>): Promise<T> {
    const ahead = joinedWorkAhead(this)
    return ahead === undefined ? run() : ahead.then(run)
  }
}
