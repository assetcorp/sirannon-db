import { encodeWireRowsInPlace } from './cdc/encoding.js'
import type { ConnectionPool } from './connection-pool.js'
import {
  addRowCounts,
  allMetered,
  type Metered,
  type RowCounts,
  rowCountsOf,
  withRowCounts,
} from './driver/row-counts.js'
import type { BatchSummary, SQLiteConnection, SQLiteStatement } from './driver/types.js'
import { QueryError, SirannonError } from './errors.js'
import { ExecutionDeadline, timeLimitedBatches, timeLimitedStatement } from './execution-deadline.js'
import { trustedStatement } from './prepared-statements.js'
import { assertSqlAllowed } from './sql-guard.js'
import type { BulkLoadResult, ExecuteResult, Params } from './types.js'
import { checkedStatement, refuseRowidChangingVacuum } from './vacuum-refusal.js'

export function bindParams(params?: Params): unknown[] {
  if (params === undefined) return []
  if (Array.isArray(params)) return params
  return [params]
}

/**
 * Returns the error that Sirannon raises for a failed statement, keeping the row counts that the driver set on the original error.
 *
 * @param err - The error that the driver raised.
 * @param sql - The statement that failed.
 * @returns `err` itself when it is a `SirannonError`, and otherwise a `QueryError` naming the statement.
 * @internal
 */
export function asQueryError(err: unknown, sql: string): Error {
  if (err instanceof SirannonError) return err
  return withRowCounts(new QueryError(err instanceof Error ? err.message : String(err), sql), rowCountsOf(err))
}

/**
 * Returns a result holding only the change count and the last inserted row id, so that row counts stay out of what a caller receives.
 *
 * @param result - A result that can hold row counts.
 * @returns `result` itself when it holds no row counts, and otherwise a copy without them.
 * @internal
 */
export function withoutRowCounts(result: ExecuteResult): ExecuteResult {
  if (rowCountsOf(result) === undefined) return result
  return { changes: result.changes, lastInsertRowId: result.lastInsertRowId }
}

function metered<V>(value: V, counts: RowCounts | undefined): Metered<V> {
  return counts === undefined ? { value } : { value, rowsRead: counts.rowsRead, rowsWritten: counts.rowsWritten }
}

function preparedStatement(handle: SQLiteStatement | Promise<SQLiteStatement>, timeLimitMs: number | undefined) {
  if (timeLimitMs === undefined) return handle
  return handle instanceof Promise
    ? handle.then(stmt => timeLimitedStatement(stmt, timeLimitMs))
    : timeLimitedStatement(handle, timeLimitMs)
}

/**
 * Executes a read on one connection and returns the rows with their values decoded.
 *
 * @param conn - The connection that executes the read.
 * @param sql - The statement to execute.
 * @param params - The values to bind to the statement, named or positional.
 * @param leasedFrom - The pool that leased `conn` through {@link ConnectionPool.leaseReader}, which gets the lease
 * back once the read settles.
 * @param timeLimitMs - The milliseconds that the read can take, or `undefined` for no limit.
 * @returns The rows with their values decoded.
 * @internal
 */
export async function query<T = Record<string, unknown>>(
  conn: SQLiteConnection,
  sql: string,
  params?: Params,
  leasedFrom?: ConnectionPool,
  timeLimitMs?: number,
): Promise<T[]> {
  try {
    const handle = preparedStatement(checkedStatement(conn, sql), timeLimitMs)
    const stmt = handle instanceof Promise ? await handle : handle
    return await stmt.all<T>(...bindParams(params))
  } catch (err) {
    throw asQueryError(err, sql)
  } finally {
    leasedFrom?.releaseReader()
  }
}

/**
 * Executes a read on one connection and returns the rows, with the statement's row counts when the driver reports them.
 *
 * @param conn - The connection that executes the read.
 * @param sql - The statement to execute.
 * @param params - The values to bind to the statement, named or positional.
 * @param leasedFrom - The pool that leased `conn` through {@link ConnectionPool.leaseReader}, which gets the lease
 * back once the read settles.
 * @param timeLimitMs - The milliseconds that the read can take, or `undefined` for no limit.
 * @returns The rows, with `rowsRead` and `rowsWritten` from a driver that reports `rowCounts`.
 * @internal
 */
export async function queryMetered<T = Record<string, unknown>>(
  conn: SQLiteConnection,
  sql: string,
  params?: Params,
  leasedFrom?: ConnectionPool,
  timeLimitMs?: number,
): Promise<Metered<T[]>> {
  try {
    return await allMetered<T>(await preparedStatement(checkedStatement(conn, sql), timeLimitMs), bindParams(params))
  } catch (err) {
    throw asQueryError(err, sql)
  } finally {
    leasedFrom?.releaseReader()
  }
}

/**
 * Executes a read on one connection and returns the rows encoded for a network response, with the statement's row counts when the driver reports them.
 *
 * @param conn - The connection that executes the read.
 * @param sql - The statement to execute.
 * @param params - The values to bind to the statement, named or positional.
 * @param leasedFrom - The pool that leased `conn` through {@link ConnectionPool.leaseReader}, which gets the lease
 * back once the read settles.
 * @param timeLimitMs - The milliseconds that the read can take, or `undefined` for no limit.
 * @returns The encoded rows, with `rowsRead` and `rowsWritten` from a driver that reports `rowCounts`.
 * @internal
 */
export async function queryForWire(
  conn: SQLiteConnection,
  sql: string,
  params?: Params,
  leasedFrom?: ConnectionPool,
  timeLimitMs?: number,
): Promise<Metered<unknown[]>> {
  try {
    const stmt = await preparedStatement(checkedStatement(conn, sql), timeLimitMs)
    const bound = bindParams(params)
    const counted = stmt.allRaw ? stmt.allRawCounted : stmt.allCounted
    if (counted) {
      const result = await counted.apply(stmt, bound)
      return metered(encodeWireRowsInPlace(result.value as unknown[]), result)
    }
    const rows = (stmt.allRaw ? await stmt.allRaw(...bound) : await stmt.all(...bound)) as unknown[]
    return { value: encodeWireRowsInPlace(rows) }
  } catch (err) {
    throw asQueryError(err, sql)
  } finally {
    leasedFrom?.releaseReader()
  }
}

/**
 * Executes a read on one connection and returns the rows encoded for a network response, for a caller that records no
 * row counts.
 *
 * @param conn - The connection that executes the read.
 * @param sql - The statement to execute.
 * @param params - The values to bind to the statement, named or positional.
 * @param leasedFrom - The pool that leased `conn` through {@link ConnectionPool.leaseReader}, which gets the lease
 * back once the read settles.
 * @param timeLimitMs - The milliseconds that the read can take, or `undefined` for no limit.
 * @returns The encoded rows.
 * @internal
 */
export async function queryRowsForWire(
  conn: SQLiteConnection,
  sql: string,
  params?: Params,
  leasedFrom?: ConnectionPool,
  timeLimitMs?: number,
): Promise<unknown[]> {
  try {
    const handle = preparedStatement(checkedStatement(conn, sql), timeLimitMs)
    const stmt = handle instanceof Promise ? await handle : handle
    const bound = bindParams(params)
    const rows = (stmt.allRaw ? await stmt.allRaw(...bound) : await stmt.all(...bound)) as unknown[]
    return encodeWireRowsInPlace(rows)
  } catch (err) {
    throw asQueryError(err, sql)
  } finally {
    leasedFrom?.releaseReader()
  }
}

/**
 * Executes a read on one connection and returns the first row, or undefined when the read returns none.
 *
 * @param conn - The connection that executes the read.
 * @param sql - The statement to execute.
 * @param params - The values to bind to the statement, named or positional.
 * @param leasedFrom - The pool that leased `conn` through {@link ConnectionPool.leaseReader}, which gets the lease
 * back once the read settles.
 * @param timeLimitMs - The milliseconds that the read can take, or `undefined` for no limit.
 * @returns The first row, or undefined when the read returns none.
 * @internal
 */
export async function queryOne<T = Record<string, unknown>>(
  conn: SQLiteConnection,
  sql: string,
  params?: Params,
  leasedFrom?: ConnectionPool,
  timeLimitMs?: number,
): Promise<T | undefined> {
  try {
    const handle = preparedStatement(checkedStatement(conn, sql), timeLimitMs)
    const stmt = handle instanceof Promise ? await handle : handle
    return await stmt.get<T>(...bindParams(params))
  } catch (err) {
    throw asQueryError(err, sql)
  } finally {
    leasedFrom?.releaseReader()
  }
}

/**
 * Executes a read on one connection and returns the first row, with the statement's row counts when the driver reports them.
 *
 * @param conn - The connection that executes the read.
 * @param sql - The statement to execute.
 * @param params - The values to bind to the statement, named or positional.
 * @param leasedFrom - The pool that leased `conn` through {@link ConnectionPool.leaseReader}, which gets the lease
 * back once the read settles.
 * @param timeLimitMs - The milliseconds that the read can take, or `undefined` for no limit.
 * @returns The first row, or undefined when the read finds none, with `rowsRead` and `rowsWritten` from a driver that reports `rowCounts`.
 * @internal
 */
export async function queryOneMetered<T = Record<string, unknown>>(
  conn: SQLiteConnection,
  sql: string,
  params?: Params,
  leasedFrom?: ConnectionPool,
  timeLimitMs?: number,
): Promise<Metered<T | undefined>> {
  try {
    const stmt = await preparedStatement(checkedStatement(conn, sql), timeLimitMs)
    const bound = bindParams(params)
    if (stmt.getCounted) return await stmt.getCounted<T>(...bound)
    return { value: await stmt.get<T>(...bound) }
  } catch (err) {
    throw asQueryError(err, sql)
  } finally {
    leasedFrom?.releaseReader()
  }
}

/**
 * Executes one write on a connection and returns the change count and the row id of the last inserted row.
 *
 * When the driver counts rows, the result and any error also hold `rowsRead` and `rowsWritten`.
 *
 * @param conn - The connection that executes the write.
 * @param sql - The statement to execute.
 * @param params - The values to bind to the statement, named or positional.
 * @param trusted - `true` for a statement that Sirannon writes, which skips the reserved identifier check.
 * @param timeLimitMs - The milliseconds that the write can take, or `undefined` for no limit.
 * @returns The number of rows that the statement changed, and the row id of the last inserted row.
 * @internal
 */
export async function execute(
  conn: SQLiteConnection,
  sql: string,
  params?: Params,
  trusted = false,
  timeLimitMs?: number,
): Promise<ExecuteResult> {
  try {
    const handle = preparedStatement(trusted ? trustedStatement(conn, sql) : checkedStatement(conn, sql), timeLimitMs)
    const stmt = handle instanceof Promise ? await handle : handle
    const result = await stmt.run(...bindParams(params))
    return withRowCounts({ changes: result.changes, lastInsertRowId: result.lastInsertRowId }, rowCountsOf(result))
  } catch (err) {
    throw asQueryError(err, sql)
  }
}

async function forEachBatchRow(
  conn: SQLiteConnection,
  sql: string,
  paramsBatch: Params[],
  sink: (result: ExecuteResult) => void,
  timeLimitMs: number | undefined,
  check?: <T>(apply: () => Promise<T>) => Promise<T>,
): Promise<void> {
  let counts: RowCounts | undefined
  const deadline = timeLimitMs === undefined ? undefined : new ExecutionDeadline(timeLimitMs)
  try {
    const stmt = await checkedStatement(conn, sql)
    for (const params of paramsBatch) {
      const target = deadline === undefined ? stmt : timeLimitedStatement(stmt, deadline.remainingMs())
      const result = check
        ? await check(() => target.run(...bindParams(params)))
        : await target.run(...bindParams(params))
      counts = addRowCounts(counts, rowCountsOf(result))
      sink(withRowCounts({ changes: result.changes, lastInsertRowId: result.lastInsertRowId }, rowCountsOf(result)))
    }
  } catch (err) {
    throw withRowCounts(asQueryError(err, sql), addRowCounts(counts, rowCountsOf(err)))
  }
}

/**
 * Executes one statement on a connection once for each parameter set, and returns one result per set.
 *
 * @param conn - The connection that executes the statement.
 * @param sql - The statement to execute for each parameter set.
 * @param paramsBatch - One parameter set for each execution.
 * @param timeLimitMs - The milliseconds that the whole batch can take, or `undefined` for no limit.
 * @param check - Checks the effects of each execution when the transaction requires replicated acknowledgements.
 * @returns One result per parameter set, in order.
 * @internal
 */
export async function executeBatch(
  conn: SQLiteConnection,
  sql: string,
  paramsBatch: Params[],
  timeLimitMs?: number,
  check?: <T>(apply: () => Promise<T>) => Promise<T>,
): Promise<ExecuteResult[]> {
  if (conn.runBatch && !check) {
    assertSqlAllowed(sql)
    await refuseRowidChangingVacuum(conn, sql)
    try {
      const bound = paramsBatch.map(bindParams)
      if (timeLimitMs === undefined) return await conn.runBatch(sql, bound)
      return await timeLimitedBatches(conn, timeLimitMs).runBatch(sql, bound)
    } catch (err) {
      throw asQueryError(err, sql)
    }
  }
  const results: ExecuteResult[] = []
  await forEachBatchRow(
    conn,
    sql,
    paramsBatch,
    result => {
      results.push(result)
    },
    timeLimitMs,
    check,
  )
  return results
}

/**
 * Executes one statement on a connection once for each parameter set, and returns the totals with the row counts when the driver reports them.
 *
 * @param conn - The connection that executes the statement.
 * @param sql - The statement to execute for each parameter set.
 * @param paramsBatch - One parameter set for each execution.
 * @param timeLimitMs - The milliseconds that the whole batch can take, or `undefined` for no limit.
 * @returns The parameter sets applied and the rows changed, with the total `rowsRead` and `rowsWritten` from a driver that reports `rowCounts`.
 * @internal
 */
export async function executeBatchSummary(
  conn: SQLiteConnection,
  sql: string,
  paramsBatch: Params[],
  timeLimitMs?: number,
): Promise<BulkLoadResult & Partial<RowCounts>> {
  if (conn.runBatchSummary) {
    assertSqlAllowed(sql)
    await refuseRowidChangingVacuum(conn, sql)
    try {
      const bound = paramsBatch.map(bindParams)
      if (timeLimitMs === undefined) return await conn.runBatchSummary(sql, bound)
      return await timeLimitedBatches(conn, timeLimitMs).runBatchSummary(sql, bound)
    } catch (err) {
      throw asQueryError(err, sql)
    }
  }
  let changes = 0
  let counts: RowCounts | undefined
  await forEachBatchRow(
    conn,
    sql,
    paramsBatch,
    result => {
      changes += result.changes
      counts = addRowCounts(counts, rowCountsOf(result))
    },
    timeLimitMs,
  )
  const summary: BatchSummary = { rowsLoaded: paramsBatch.length, changes }
  return withRowCounts(summary, counts)
}
