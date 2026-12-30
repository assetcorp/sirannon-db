import type { ConnectionPool } from './connection-pool.js'
import type { DatabaseObserver } from './database-observability.js'
import type { Metered } from './driver/row-counts.js'
import type { SQLiteConnection } from './driver/types.js'
import { ExecutionDeadline, executionTimeoutOf } from './execution-deadline.js'
import type { QueryOutcomeMeasure } from './metrics/collector.js'
import { columnReadOutcome, readOneOutcome, readOutcome } from './metrics/outcomes.js'
import { queryWithColumnsMetered, readLimitsFrom } from './query-columns.js'
import { query, queryForWire, queryMetered, queryOne, queryOneMetered, queryRowsForWire } from './query-executor.js'
import type { RegisteredReplicationEngines, TransactionReader } from './replication-engines.js'
import { StorageMoveUnderway } from './storage/errors.js'
import type { Params, QueryOptions, QueryWithColumnsOptions, QueryWithColumnsResult } from './types.js'
import type { WriterLock } from './writer-lock.js'

export interface DatabaseReadDeps {
  pool: ConnectionPool
  writerLock: WriterLock
  observer: DatabaseObserver
  executionTimeouts: boolean
  replicationEngines?: RegisteredReplicationEngines
  transactionReader?: TransactionReader
  localPages?: () => Promise<ConnectionPool> | null
}

/**
 * Returns the rows of a read, running it on a reader connection with no hook or metric work when nothing observes
 * queries, and otherwise through the query hooks and the metrics.
 *
 * @param deps - The connection pool, writer lock, and observer of the database.
 * @param sql - The statement to execute.
 * @param params - The values to bind to the statement, named or positional.
 * @param options - The read concern that the query hooks receive, and the execution time limit.
 * @returns The rows with their values decoded.
 * @throws A `SirannonError` with `INVALID_EXECUTION_TIMEOUT` or `EXECUTION_TIMEOUT_UNSUPPORTED` before any work when
 * the driver cannot apply the execution time limit.
 * @internal
 */
export function readRows<T>(
  deps: DatabaseReadDeps,
  sql: string,
  params?: Params,
  options?: QueryOptions,
): Promise<T[]> {
  const authorize = deps.replicationEngines?.writes?.authorizeRead
  if (authorize)
    return authorize(options?.readConcern?.level).then(transactionReader =>
      readRows<T>({ ...deps, replicationEngines: undefined, transactionReader }, sql, params, options),
    )
  const local = readLocalPages(deps, options, localDeps => readRows<T>(localDeps, sql, params, options))
  if (local !== null) return local
  const limit = executionTimeoutOf(options, deps.executionTimeouts)
  if (readsUnobserved(deps)) {
    return onLeasedReader(deps, limit, (conn, remaining) => query<T>(conn, sql, params, deps.pool, remaining))
  }
  return deps.observer.withQueryHooks(sql, params, options, () =>
    onReadConnection(
      deps,
      sql,
      (conn, leasedFrom, remaining) => queryMetered<T>(conn, sql, params, leasedFrom, remaining),
      readOutcome,
      limit,
    ),
  )
}

/**
 * Returns the rows of a read encoded for a network response, running it on a reader connection with no hook or
 * metric work when nothing observes queries, and otherwise through the query hooks and the metrics.
 *
 * @param deps - The connection pool, writer lock, and observer of the database.
 * @param sql - The statement to execute.
 * @param params - The values to bind to the statement, named or positional.
 * @param options - The read concern that the query hooks receive, and the execution time limit.
 * @returns The rows with every value encoded for the wire.
 * @throws A `SirannonError` with `INVALID_EXECUTION_TIMEOUT` or `EXECUTION_TIMEOUT_UNSUPPORTED` before any work when
 * the driver cannot apply the execution time limit.
 * @internal
 */
export function readWireRows(
  deps: DatabaseReadDeps,
  sql: string,
  params?: Params,
  options?: QueryOptions,
): Promise<unknown[]> {
  const authorize = deps.replicationEngines?.writes?.authorizeRead
  if (authorize)
    return authorize(options?.readConcern?.level).then(transactionReader =>
      readWireRows({ ...deps, replicationEngines: undefined, transactionReader }, sql, params, options),
    )
  const local = readLocalPages(deps, options, localDeps => readWireRows(localDeps, sql, params, options))
  if (local !== null) return local
  const limit = executionTimeoutOf(options, deps.executionTimeouts)
  if (readsUnobserved(deps)) {
    return onLeasedReader(deps, limit, (conn, remaining) => queryRowsForWire(conn, sql, params, deps.pool, remaining))
  }
  return deps.observer.withQueryHooks(sql, params, options, () =>
    onReadConnection(
      deps,
      sql,
      (conn, leasedFrom, remaining) => queryForWire(conn, sql, params, leasedFrom, remaining),
      readOutcome,
      limit,
    ),
  )
}

/**
 * Returns the first row of a read, running it on a reader connection with no hook or metric work when nothing
 * observes queries, and otherwise through the query hooks and the metrics.
 *
 * @param deps - The connection pool, writer lock, and observer of the database.
 * @param sql - The statement to execute.
 * @param params - The values to bind to the statement, named or positional.
 * @param options - The read concern that the query hooks receive, and the execution time limit.
 * @returns The first row, or undefined when the statement returns none.
 * @throws A `SirannonError` with `INVALID_EXECUTION_TIMEOUT` or `EXECUTION_TIMEOUT_UNSUPPORTED` before any work when
 * the driver cannot apply the execution time limit.
 * @internal
 */
export function readOneRow<T>(
  deps: DatabaseReadDeps,
  sql: string,
  params?: Params,
  options?: QueryOptions,
): Promise<T | undefined> {
  const authorize = deps.replicationEngines?.writes?.authorizeRead
  if (authorize)
    return authorize(options?.readConcern?.level).then(transactionReader =>
      readOneRow<T>({ ...deps, replicationEngines: undefined, transactionReader }, sql, params, options),
    )
  const local = readLocalPages(deps, options, localDeps => readOneRow<T>(localDeps, sql, params, options))
  if (local !== null) return local
  const limit = executionTimeoutOf(options, deps.executionTimeouts)
  if (readsUnobserved(deps)) {
    return onLeasedReader(deps, limit, (conn, remaining) => queryOne<T>(conn, sql, params, deps.pool, remaining))
  }
  return deps.observer.withQueryHooks(sql, params, options, () =>
    onReadConnection(
      deps,
      sql,
      (conn, leasedFrom, remaining) => queryOneMetered<T>(conn, sql, params, leasedFrom, remaining),
      readOneOutcome,
      limit,
    ),
  )
}

/**
 * Returns the details of each column of a read with every row as an array, stopping at the caller's `maxRows` and
 * `maxBytes`, running it on a reader connection with no hook or metric work when nothing observes queries, and
 * otherwise through the query hooks and the metrics.
 *
 * @param deps - The connection pool, writer lock, and observer of the database.
 * @param sql - The statement to execute.
 * @param params - The values to bind to the statement, named or positional.
 * @param options - The read concern that the query hooks receive, and the two limits.
 * @param rawIntegers - `true` when the caller encodes the rows for the wire, so the driver can leave integers raw.
 * @returns The columns, the rows, and the limit that stopped the read.
 * @throws A `SirannonError` with `INVALID_READ_LIMIT` before any work when a limit is not a non-negative safe integer.
 * @internal
 */
export function readColumnRows(
  deps: DatabaseReadDeps,
  sql: string,
  params: Params | undefined,
  options: QueryWithColumnsOptions | undefined,
  rawIntegers: boolean,
): Promise<QueryWithColumnsResult> {
  const authorize = deps.replicationEngines?.writes?.authorizeRead
  if (authorize)
    return authorize(options?.readConcern?.level).then(transactionReader =>
      readColumnRows({ ...deps, replicationEngines: undefined, transactionReader }, sql, params, options, rawIntegers),
    )
  const local = readLocalPages(deps, options, localDeps => readColumnRows(localDeps, sql, params, options, rawIntegers))
  if (local !== null) return local
  const limits = readLimitsFrom(options, rawIntegers)
  const limit = executionTimeoutOf(options, deps.executionTimeouts)
  if (readsUnobserved(deps)) {
    return onLeasedReader(deps, limit, (conn, remaining) =>
      queryWithColumnsMetered(conn, sql, params, limits, deps.pool, remaining),
    ).then(read => read.value)
  }
  return deps.observer.withQueryHooks(sql, params, options, () =>
    onReadConnection(
      deps,
      sql,
      (conn, leasedFrom, remaining) => queryWithColumnsMetered(conn, sql, params, limits, leasedFrom, remaining),
      columnReadOutcome,
      limit,
    ),
  )
}

function readLocalPages<T>(
  deps: DatabaseReadDeps,
  options: QueryOptions | undefined,
  read: (deps: DatabaseReadDeps) => Promise<T>,
): Promise<T> | null {
  const { localPages, writerLock } = deps
  if (options?.localPagesOnly !== true || localPages === undefined || deps.transactionReader) return null
  const readers = localPages()
  if (readers === null) return null
  return readers.then(async pool => {
    try {
      return await read({ ...deps, pool, localPages: undefined })
    } catch (err) {
      if (localPages() === readers) throw err
      await writerLock.run(async () => undefined)
      return read(deps)
    }
  })
}

async function onOpenReader<T>(deps: DatabaseReadDeps, opened: Promise<void>, call: () => Promise<T>): Promise<T> {
  let opening: Promise<void> | null = opened
  while (opening !== null) {
    try {
      await opening
    } catch (err) {
      if (!(err instanceof StorageMoveUnderway)) throw err
      await deps.writerLock.run(async () => undefined)
    }
    opening = deps.pool.readerReady()
  }
  return call()
}

function readsUnobserved(deps: DatabaseReadDeps): boolean {
  return !deps.transactionReader && deps.pool.readerCount > 0 && !deps.observer.observesQueries
}

async function onReadConnection<T>(
  deps: DatabaseReadDeps,
  sql: string,
  op: (conn: SQLiteConnection, leasedFrom?: ConnectionPool, timeLimitMs?: number) => Promise<Metered<T>>,
  measure: QueryOutcomeMeasure<Metered<T>>,
  limit: number | undefined,
): Promise<T> {
  const held = deps.transactionReader
  if (held) {
    const tracked = () =>
      deps.observer.track(
        sql,
        () => withReadDeadline(deps, limit, remaining => op(held.conn, undefined, remaining)),
        measure,
      )
    return (await (held.join ? held.join(sql, tracked) : tracked())).value
  }
  const refusal = deps.pool.readerCount === 0 ? deps.writerLock.callerRefusal() : null
  if (refusal !== null) throw refusal
  if (deps.pool.readerCount === 0) {
    const metered = await deps.writerLock.run(() =>
      deps.observer.track(
        sql,
        () => withReadDeadline(deps, limit, remaining => op(deps.pool.acquireWriter(), undefined, remaining)),
        measure,
      ),
    )
    return metered.value
  }
  const call = () =>
    deps.observer.track(
      sql,
      () => withReadDeadline(deps, limit, remaining => op(deps.pool.leaseReader(), deps.pool, remaining)),
      measure,
    )
  const opening = deps.pool.readerReady()
  const metered = await (opening === null ? call() : onOpenReader(deps, opening, call))
  return metered.value
}

function onLeasedReader<T>(
  deps: DatabaseReadDeps,
  limit: number | undefined,
  read: (conn: SQLiteConnection, timeLimitMs: number | undefined) => Promise<T>,
): Promise<T> {
  const call = () => withReadDeadline(deps, limit, remaining => read(deps.pool.leaseReader(), remaining))
  const opening = deps.pool.readerReady()
  return opening === null ? call() : onOpenReader(deps, opening, call)
}

function withReadDeadline<T>(
  deps: DatabaseReadDeps,
  limit: number | undefined,
  read: (timeLimitMs: number | undefined) => Promise<T>,
): Promise<T> {
  const enclosing = deps.transactionReader?.deadline ?? deps.writerLock.callbackDeadline()
  return enclosing === null ? read(limit) : new ExecutionDeadline(limit, enclosing).run(read)
}
