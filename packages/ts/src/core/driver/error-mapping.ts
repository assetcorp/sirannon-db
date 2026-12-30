import type { SirannonError } from '../errors.js'
import { bindPages } from './pages.js'
import { rowCountsOf, withRowCounts } from './row-counts.js'
import { wrapStatementCalls } from './statement-calls.js'
import type { GroupRunOutcome, SQLiteConnection, SQLiteStatement, TimeLimitedBatches } from './types.js'

/**
 * Returns the error that a caller receives for a failure of the driver, or `null` for a failure that stays as it is.
 *
 * @internal
 */
export type ErrorTranslation = (failure: unknown) => SirannonError | null

/**
 * Returns a connection with the same members that replaces the failures of its calls.
 *
 * @param connection - The connection from a driver.
 * @param translate - Chooses the replacement of each failure. The replacement keeps the row counts of the failure.
 * @returns The connection.
 * @internal
 */
export function mapConnectionErrors(connection: SQLiteConnection, translate: ErrorTranslation): SQLiteConnection {
  async function guarded<T>(call: () => Promise<T>): Promise<T> {
    try {
      return await call()
    } catch (err) {
      const replacement = translate(err)
      throw replacement === null ? err : withRowCounts(replacement, rowCountsOf(err))
    }
  }

  function guardedStatement(statement: SQLiteStatement): SQLiteStatement {
    const result = wrapStatementCalls(statement, guarded)
    const { withTimeLimit } = statement
    if (withTimeLimit) {
      result.withTimeLimit = timeLimitMs => guardedStatement(withTimeLimit.call(statement, timeLimitMs))
    }
    return result
  }

  function guardedBatches(batches: TimeLimitedBatches): TimeLimitedBatches {
    return {
      runBatch: (sql, batch) => guarded(() => batches.runBatch(sql, batch)),
      runBatchSummary: (sql, batch) => guarded(() => batches.runBatchSummary(sql, batch)),
    }
  }

  function guardedOutcome(outcome: GroupRunOutcome): GroupRunOutcome {
    const replacement = outcome.ok ? null : translate(outcome.error)
    if (outcome.ok || replacement === null) return outcome
    const { message, name, code } = replacement
    return { ...outcome, error: { ...outcome.error, message, name, code } }
  }

  const result: SQLiteConnection = {
    exec: sql => guarded(() => connection.exec(sql)),
    prepare: async sql => guardedStatement(await guarded(() => connection.prepare(sql))),
    transaction: fn => guarded(() => connection.transaction(() => fn(result))),
    close: () => connection.close(),
    ...(connection.copyRunsOffCallerThread === undefined
      ? {}
      : { copyRunsOffCallerThread: connection.copyRunsOffCallerThread }),
  }
  const {
    loadExtension,
    copyDatabase,
    runBatch,
    runBatchSummary,
    runGroup,
    startChangeCapture,
    takeCapturedChanges,
    stopChangeCapture,
    applyCapturedChanges,
    permitSchemaWrites,
    withTimeLimit,
  } = connection
  if (withTimeLimit) result.withTimeLimit = timeLimitMs => guardedBatches(withTimeLimit.call(connection, timeLimitMs))
  if (loadExtension) result.loadExtension = path => loadExtension.call(connection, path)
  if (copyDatabase) result.copyDatabase = request => guarded(() => copyDatabase.call(connection, request))
  if (runBatch) result.runBatch = (sql, batch) => guarded(() => runBatch.call(connection, sql, batch))
  if (runBatchSummary) {
    result.runBatchSummary = (sql, batch) => guarded(() => runBatchSummary.call(connection, sql, batch))
  }
  if (runGroup) {
    result.runGroup = async (units, opening) =>
      (await guarded(() => runGroup.call(connection, units, opening))).map(guardedOutcome)
  }
  if (startChangeCapture) result.startChangeCapture = () => startChangeCapture.call(connection)
  if (takeCapturedChanges) result.takeCapturedChanges = () => guarded(() => takeCapturedChanges.call(connection))
  if (stopChangeCapture) result.stopChangeCapture = () => stopChangeCapture.call(connection)
  if (applyCapturedChanges) {
    result.applyCapturedChanges = changes => guarded(() => applyCapturedChanges.call(connection, changes))
  }
  if (permitSchemaWrites) result.permitSchemaWrites = () => permitSchemaWrites.call(connection)
  bindPages(result, connection)
  return result
}
