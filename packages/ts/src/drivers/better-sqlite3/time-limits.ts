import { rowCountsOf, withRowCounts } from '../../core/driver/row-counts.js'
import { wrapStatementCalls } from '../../core/driver/statement-calls.js'
import type { SQLiteConnection, SQLiteStatement, TimeLimitedBatches } from '../../core/driver/types.js'
import { ExecutionTimeoutError } from '../../core/errors.js'
import type { SirannonSqliteFeature } from './sirannon-sqlite.js'

const SQLITE_INTERRUPT_CODE = 'SQLITE_INTERRUPT'

/**
 * The statement interrupt that the `executionTimeouts` option needs from Sirannon's SQLite build.
 *
 * @internal
 */
export const EXECUTION_TIMEOUTS_FEATURE: SirannonSqliteFeature = {
  option: 'executionTimeouts',
  code: 'EXECUTION_TIMEOUT_UNSUPPORTED',
  description: 'statement interrupt',
  presentIn: addon => typeof addon.Database?.prototype?.runWithTimeLimit === 'function',
}

/**
 * A better-sqlite3 database from Sirannon's SQLite build, with the call that interrupts a statement past a time
 * limit.
 *
 * @internal
 */
export interface InterruptingDatabase {
  runWithTimeLimit<T>(timeLimitMs: number, call: () => T): T
}

function asTimeout(err: unknown, timeLimitMs: number): unknown {
  if (typeof err !== 'object' || err === null || (err as { code?: unknown }).code !== SQLITE_INTERRUPT_CODE) return err
  const timeout = new ExecutionTimeoutError(
    `The statement ran past its time limit of ${Math.ceil(timeLimitMs)} ms, so SQLite stopped it and rolled back its write`,
  )
  return withRowCounts(timeout, rowCountsOf(err))
}

async function underTimeLimit<T>(db: InterruptingDatabase, timeLimitMs: number, call: () => Promise<T>): Promise<T> {
  let pending: Promise<T>
  try {
    pending = db.runWithTimeLimit(timeLimitMs, call)
  } catch (err) {
    throw asTimeout(err, timeLimitMs)
  }
  try {
    return await pending
  } catch (err) {
    throw asTimeout(err, timeLimitMs)
  }
}

/**
 * Returns a statement whose every call runs under a time limit, for a statement whose calls execute their SQL
 * synchronously before they return their promise, as every better-sqlite3 statement call does.
 *
 * @param statement - The driver statement.
 * @param db - The database that the statement belongs to.
 * @param timeLimitMs - The milliseconds that each call can take.
 * @returns The statement whose calls fail with an `ExecutionTimeoutError` once SQLite interrupts them.
 * @internal
 */
export function timeLimitedStatement(
  statement: SQLiteStatement,
  db: InterruptingDatabase,
  timeLimitMs: number,
): SQLiteStatement {
  return wrapStatementCalls(statement, call => underTimeLimit(db, timeLimitMs, call))
}

/**
 * Returns the batch calls of a connection, each under a time limit.
 *
 * @param conn - The driver connection, whose batch calls execute their SQL synchronously.
 * @param db - The database that the connection wraps.
 * @param timeLimitMs - The milliseconds that each call can take.
 * @returns The batch calls, which fail with an `ExecutionTimeoutError` once SQLite interrupts them.
 * @internal
 */
export function timeLimitedBatches(
  conn: Required<Pick<SQLiteConnection, 'runBatch' | 'runBatchSummary'>>,
  db: InterruptingDatabase,
  timeLimitMs: number,
): TimeLimitedBatches {
  return {
    runBatch: (sql, paramsBatch) => underTimeLimit(db, timeLimitMs, () => conn.runBatch(sql, paramsBatch)),
    runBatchSummary: (sql, paramsBatch) =>
      underTimeLimit(db, timeLimitMs, () => conn.runBatchSummary(sql, paramsBatch)),
  }
}
