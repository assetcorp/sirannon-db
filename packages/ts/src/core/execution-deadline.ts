import type { SQLiteConnection, SQLiteStatement, TimeLimitedBatches } from './driver/types.js'
import { ExecutionTimeoutError, SirannonError } from './errors.js'
import type { ExecutionTimeoutOptions } from './query-types.js'

/**
 * The largest `executionTimeoutMs` that Sirannon accepts, which is the longest delay that a JavaScript timer can hold.
 *
 * @internal
 */
export const MAX_EXECUTION_TIMEOUT_MS = 2_147_483_647

const UNSUPPORTED_MESSAGE =
  "This database's driver cannot interrupt a statement, because its executionTimeouts capability is false, so a call with executionTimeoutMs cannot run on it. The better-sqlite3 driver interrupts statements when you create it with betterSqlite3({ executionTimeouts: true })"

const TRANSACTION_TIMED_OUT_MESSAGE =
  'A statement in this transaction ran past its execution time limit, so SQLite rolled the transaction back and it executes no further statements'

function describe(value: unknown): string {
  if (typeof value === 'number' || typeof value === 'bigint' || typeof value === 'boolean') return String(value)
  if (value === null) return 'null'
  return typeof value
}

function currentTimeMs(): number {
  return globalThis.performance.now()
}

/**
 * Returns the error that Sirannon raises for a call with `executionTimeoutMs` on a driver that cannot interrupt a
 * statement.
 *
 * @returns A `SirannonError` with `EXECUTION_TIMEOUT_UNSUPPORTED`.
 * @internal
 */
export function executionTimeoutUnsupported(): SirannonError {
  return new SirannonError(UNSUPPORTED_MESSAGE, 'EXECUTION_TIMEOUT_UNSUPPORTED')
}

/**
 * Returns the caller's `executionTimeoutMs` after checking it, before the call does any work.
 *
 * @param options - The caller's options.
 * @param supported - `true` when the driver reports `executionTimeouts`.
 * @returns The limit in milliseconds, or `undefined` when the caller set none.
 * @throws A `SirannonError` with `INVALID_EXECUTION_TIMEOUT` when the limit is not an integer from 1 to
 * 2147483647, and with `EXECUTION_TIMEOUT_UNSUPPORTED` when the driver cannot interrupt a statement.
 * @internal
 */
export function executionTimeoutOf(
  options: ExecutionTimeoutOptions | undefined,
  supported: boolean,
): number | undefined {
  const value: unknown = options?.executionTimeoutMs
  if (value === undefined) return undefined
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 1 || value > MAX_EXECUTION_TIMEOUT_MS) {
    throw new SirannonError(
      `executionTimeoutMs must be an integer from 1 to ${MAX_EXECUTION_TIMEOUT_MS}, and it was ${describe(value)}`,
      'INVALID_EXECUTION_TIMEOUT',
    )
  }
  if (!supported) throw executionTimeoutUnsupported()
  return value
}

/**
 * Returns `true` when an error means that a statement ran past its time limit.
 *
 * @param err - The error that a call raised.
 * @returns `true` for an error whose code is `EXECUTION_TIMEOUT`.
 * @internal
 */
export function isExecutionTimeout(err: unknown): boolean {
  return err instanceof SirannonError && err.code === 'EXECUTION_TIMEOUT'
}

/**
 * The time that a transaction has left, which every statement of the transaction takes its time limit from. A
 * transaction that joins an enclosing one also stops at the enclosing deadline, and a timeout inside it ends the
 * enclosing transaction too, because SQLite rolls back the whole transaction when it interrupts a write.
 *
 * @internal
 */
export class ExecutionDeadline {
  private readonly expiresAtMs: number
  private expiredMessage: string | null = null

  /**
   * @param limitMs - The milliseconds that the transaction can take from now, or `undefined` for no limit of its own.
   * @param enclosing - The deadline of the transaction that this one joins, or `null`.
   */
  constructor(
    private readonly limitMs: number | undefined,
    private readonly enclosing: ExecutionDeadline | null = null,
  ) {
    this.expiresAtMs = limitMs === undefined ? Number.POSITIVE_INFINITY : currentTimeMs() + limitMs
  }

  /**
   * Returns the milliseconds that the next statement can take.
   *
   * @returns The milliseconds left, or `undefined` when neither this transaction nor an enclosing one sets a limit.
   * @throws An `ExecutionTimeoutError` once the time has run out, or once a statement of the transaction timed out.
   */
  remainingMs(): number | undefined {
    if (this.expiredMessage !== null) throw new ExecutionTimeoutError(this.expiredMessage)
    const enclosingRemaining = this.enclosing === null ? undefined : this.enclosing.remainingMs()
    if (this.limitMs === undefined) return enclosingRemaining
    const remaining = this.expiresAtMs - currentTimeMs()
    if (remaining <= 0) {
      const message = `This transaction ran past its execution time limit of ${this.limitMs} ms, so Sirannon rolled it back and it executes no further statements`
      this.expire(message)
      throw new ExecutionTimeoutError(message)
    }
    return enclosingRemaining === undefined ? remaining : Math.min(remaining, enclosingRemaining)
  }

  /**
   * Ends this transaction and every enclosing one, so that each refuses its later statements and its commit.
   *
   * @param message - The message of the error that the later statements raise.
   */
  expire(message: string = TRANSACTION_TIMED_OUT_MESSAGE): void {
    if (this.expiredMessage === null) this.expiredMessage = message
    this.enclosing?.expire(TRANSACTION_TIMED_OUT_MESSAGE)
  }

  /**
   * Runs one step of the transaction under the time that the transaction has left, and ends the transaction when
   * the step times out.
   *
   * @param step - The work, which receives the milliseconds left, or `undefined` when no limit applies.
   * @returns What `step` returns.
   */
  async run<T>(step: (timeLimitMs: number | undefined) => Promise<T>): Promise<T> {
    const timeLimitMs = this.remainingMs()
    try {
      return await step(timeLimitMs)
    } catch (err) {
      if (isExecutionTimeout(err)) this.expire()
      throw err
    }
  }
}

/**
 * Returns a statement whose calls stop at a time limit.
 *
 * @param stmt - The prepared statement.
 * @param timeLimitMs - The milliseconds that the call can take, or `undefined` for no limit.
 * @returns `stmt` itself without a limit, and otherwise the driver's time-limited statement.
 * @throws A `SirannonError` with `EXECUTION_TIMEOUT_UNSUPPORTED` when the driver cannot interrupt the statement.
 * @internal
 */
export function timeLimitedStatement(stmt: SQLiteStatement, timeLimitMs: number | undefined): SQLiteStatement {
  if (timeLimitMs === undefined) return stmt
  if (!stmt.withTimeLimit) throw executionTimeoutUnsupported()
  return stmt.withTimeLimit(timeLimitMs)
}

/**
 * Returns the batch calls of a connection, stopping at a time limit.
 *
 * @param conn - The connection.
 * @param timeLimitMs - The milliseconds that the call can take.
 * @returns The driver's time-limited batch calls.
 * @throws A `SirannonError` with `EXECUTION_TIMEOUT_UNSUPPORTED` when the driver cannot interrupt the batch.
 * @internal
 */
export function timeLimitedBatches(conn: SQLiteConnection, timeLimitMs: number): TimeLimitedBatches {
  if (!conn.withTimeLimit) throw executionTimeoutUnsupported()
  return conn.withTimeLimit(timeLimitMs)
}
