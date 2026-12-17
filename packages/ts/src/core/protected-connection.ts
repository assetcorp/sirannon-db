import { bindPages } from './driver/pages.js'
import { rowCountsOf, withRowCounts } from './driver/row-counts.js'
import type {
  GroupRunOutcome,
  GroupRunStatement,
  SQLiteConnection,
  SQLiteStatement,
  TimeLimitedBatches,
} from './driver/types.js'
import { ForbiddenSqlError, SirannonError } from './errors.js'
import { isKeyword, tokenizeSql } from './live/sql-tokens.js'
import { prepareTrusted, trustedStatement } from './prepared-statements.js'
import { assertSqlAllowed } from './sql-guard.js'
import { busyTimeoutWriters, setBusyTimeout } from './system-catalog/busy-timeout.js'

interface TransactionState {
  tail: Promise<void>
  aborted?: SirannonError
  ended?: boolean
}

function checkSettings(sql: string, managed: ReadonlySet<string>): void {
  if (!/pragma/i.test(sql)) return
  const tokens = tokenizeSql(sql).filter(token => token.value !== '\uFEFF' || token.quoted)
  for (let i = 0; i < tokens.length; i++) {
    if (!isKeyword(tokens[i], 'pragma')) continue
    const index = tokens[i + 2]?.value === '.' ? i + 3 : i + 1
    const token = tokens[index]
    const assignment = tokens[index + 1]?.value
    if (!token || (assignment !== '=' && assignment !== '(')) continue
    const name = token.kind === 'string' ? token.lower.slice(1, -1) : token.lower
    if (managed.has(name)) throw new ForbiddenSqlError(`Sirannon configures PRAGMA ${name} when the connection opens`)
  }
}

function sqliteFull(error: unknown): boolean {
  if (typeof error !== 'object' || error === null || error instanceof SirannonError) return false
  const native = error as { message?: unknown; code?: unknown; errcode?: unknown }
  return (
    native.code === 'SQLITE_FULL' ||
    native.code === 13 ||
    native.errcode === 13 ||
    (typeof native.message === 'string' && /database or disk is full/i.test(native.message))
  )
}

function sizeLimitError(limit: number): SirannonError {
  return new SirannonError(
    `SQLite could not allocate another page. The database limit is ${limit} bytes`,
    'DATABASE_SIZE_LIMIT',
  )
}

function checkGroupStatement(statement: GroupRunStatement, managed: ReadonlySet<string>): void {
  if (!statement.trusted) assertSqlAllowed(statement.sql)
  checkSettings(statement.sql, managed)
}

/**
 * Protects the settings on a connection and reports when SQLite refuses to grow the database.
 *
 * @param conn - The configured connection.
 * @param managed - The pragmas that the database options control.
 * @param limit - The maximum database size in bytes.
 * @returns The connection that the database uses for reads and writes.
 * @internal
 */
export function protectConnection(
  conn: SQLiteConnection,
  managed: ReadonlySet<string>,
  limit?: number,
): SQLiteConnection {
  return wrapConnection(conn, managed, limit, {})
}

function wrapConnection(
  conn: SQLiteConnection,
  managed: ReadonlySet<string>,
  limit: number | undefined,
  context: { current?: TransactionState },
  scope?: TransactionState,
): SQLiteConnection {
  async function invoke<T>(call: () => Promise<T>, tx?: TransactionState): Promise<T> {
    if (tx?.aborted) throw tx.aborted
    try {
      return await call()
    } catch (error) {
      if (limit === undefined || !sqliteFull(error)) throw error
      const full = withRowCounts(sizeLimitError(limit), rowCountsOf(error))
      if (tx) tx.aborted = full
      throw full
    }
  }

  function checked<T>(call: () => Promise<T>): Promise<T> {
    const tx = scope ?? context.current
    if (tx?.ended) return Promise.reject(new SirannonError('This transaction has ended', 'TRANSACTION_CLOSED'))
    if (!tx || limit === undefined) return invoke(call)
    const result = tx.tail.then(() => invoke(call, tx))
    tx.tail = result.then(
      () => {},
      () => {},
    )
    return result
  }

  function statement(stmt: SQLiteStatement): SQLiteStatement {
    const allRaw = stmt.allRaw?.bind(stmt)
    const allCounted = stmt.allCounted?.bind(stmt)
    const getCounted = stmt.getCounted?.bind(stmt)
    const allRawCounted = stmt.allRawCounted?.bind(stmt)
    const allWithColumns = stmt.allWithColumns?.bind(stmt)
    const withTimeLimit = stmt.withTimeLimit?.bind(stmt)
    return {
      all: (...params) => checked(() => stmt.all(...params)),
      get: (...params) => checked(() => stmt.get(...params)),
      run: (...params) => checked(() => stmt.run(...params)),
      ...(allRaw && { allRaw: <T>(...params: unknown[]) => checked(() => allRaw<T>(...params)) }),
      ...(allCounted && { allCounted: <T>(...params: unknown[]) => checked(() => allCounted<T>(...params)) }),
      ...(getCounted && { getCounted: <T>(...params: unknown[]) => checked(() => getCounted<T>(...params)) }),
      ...(allRawCounted && { allRawCounted: <T>(...params: unknown[]) => checked(() => allRawCounted<T>(...params)) }),
      ...(allWithColumns && {
        allWithColumns: (limits, ...params) => checked(() => allWithColumns(limits, ...params)),
      }),
      ...(withTimeLimit && { withTimeLimit: ms => statement(withTimeLimit(ms)) }),
    }
  }

  function batches(raw: TimeLimitedBatches): TimeLimitedBatches {
    return {
      runBatch: (sql, params) => {
        checkSettings(sql, managed)
        return checked(() => raw.runBatch(sql, params))
      },
      runBatchSummary: (sql, params) => {
        checkSettings(sql, managed)
        return checked(() => raw.runBatchSummary(sql, params))
      },
    }
  }

  const secured: SQLiteConnection = {
    close: () => conn.close(),
    copyRunsOffCallerThread: conn.copyRunsOffCallerThread,
    loadExtension: conn.loadExtension?.bind(conn),
    copyDatabase: conn.copyDatabase?.bind(conn),
    startChangeCapture: conn.startChangeCapture?.bind(conn),
    stopChangeCapture: conn.stopChangeCapture?.bind(conn),
    takeCapturedChanges: conn.takeCapturedChanges?.bind(conn),
    applyCapturedChanges: conn.applyCapturedChanges?.bind(conn),
    async prepare(sql) {
      checkSettings(sql, managed)
      return statement(await checked(() => conn.prepare(sql)))
    },
    ...(scope && {
      async [prepareTrusted](sql: string) {
        checkSettings(sql, managed)
        return statement(await checked(() => Promise.resolve(trustedStatement(conn, sql))))
      },
    }),
    async exec(sql) {
      checkSettings(sql, managed)
      if (sql === 'ROLLBACK') {
        await context.current?.tail
        context.current = undefined
        return conn.exec(sql)
      }
      await checked(() => conn.exec(sql))
      if (sql === 'BEGIN') context.current = { tail: Promise.resolve() }
      if (sql === 'COMMIT') context.current = undefined
    },
    async transaction<T>(fn: (connection: SQLiteConnection) => Promise<T>) {
      return conn.transaction(async raw => {
        const tx: TransactionState = { tail: Promise.resolve() }
        context.current = tx
        let value: T
        try {
          value = await fn(wrapConnection(raw, managed, limit, context, tx))
        } finally {
          tx.ended = true
          await tx.tail
          context.current = undefined
        }
        if (tx.aborted) throw tx.aborted
        return value
      })
    },
  }
  const runGroup = conn.runGroup?.bind(conn)
  if (runGroup)
    secured.runGroup = async (units, opening) => {
      if (opening) checkGroupStatement(opening, managed)
      const refused = new Map<number, GroupRunOutcome>()
      for (const [index, unit] of units.entries()) {
        try {
          for (const statement of unit.statements) checkGroupStatement(statement, managed)
        } catch (error) {
          if (!(error instanceof ForbiddenSqlError)) throw error
          refused.set(index, { ok: false, error: { code: error.code, name: error.name, message: error.message } })
        }
      }
      const allowed = refused.size ? units.filter((_, index) => !refused.has(index)) : units
      const raw = allowed.length ? await checked(() => runGroup(allowed, opening)) : []
      const outcomes =
        limit === undefined
          ? raw
          : raw.map(outcome => {
              if (outcome.ok || !sqliteFull(outcome.error)) return outcome
              const error = sizeLimitError(limit)
              return {
                ...outcome,
                error: { ...outcome.error, code: error.code, name: error.name, message: error.message },
              }
            })
      if (!refused.size) return outcomes
      let position = 0
      return units.map((_, index) => refused.get(index) ?? outcomes[position++])
    }
  if (managed.has('busy_timeout')) busyTimeoutWriters.set(secured, ms => setBusyTimeout(conn, ms))
  const runBatch = conn.runBatch?.bind(conn)
  const runBatchSummary = conn.runBatchSummary?.bind(conn)
  if (runBatch)
    secured.runBatch = (sql, params) => {
      checkSettings(sql, managed)
      return checked(() => runBatch(sql, params))
    }
  if (runBatchSummary)
    secured.runBatchSummary = (sql, params) => {
      checkSettings(sql, managed)
      return checked(() => runBatchSummary(sql, params))
    }
  const timed = conn.withTimeLimit?.bind(conn)
  if (timed) secured.withTimeLimit = ms => batches(timed(ms))
  bindPages(secured, conn)
  return secured
}
