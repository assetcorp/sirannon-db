import type { SqliteInArgs, SqliteResultSet, SqliteStatement, SqliteValue } from '@mastra/libsql'

const MIN_SQLITE_INTEGER = -9223372036854775808n
const MAX_SQLITE_INTEGER = 9223372036854775807n

export interface PlainStatement {
  readonly sql: string
  readonly params: unknown[] | Record<string, unknown>
}

function boundValue(value: unknown): unknown {
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw new RangeError('Only finite numbers can be bound to a statement, so Infinity and NaN cannot')
    }
    return value
  }
  if (typeof value === 'bigint') {
    if (value < MIN_SQLITE_INTEGER || value > MAX_SQLITE_INTEGER) {
      throw new RangeError('A bigint argument has to fit in a 64-bit signed integer')
    }
    return value
  }
  if (value instanceof ArrayBuffer) return new Uint8Array(value)
  if (value instanceof Date) return value.valueOf()
  if (value === undefined) throw new TypeError('undefined cannot be bound to a statement; pass null instead')
  return value
}

function boundArgs(args: SqliteInArgs | undefined): unknown[] | Record<string, unknown> {
  if (args === undefined) return []
  if (Array.isArray(args)) return args.map(boundValue)
  const named: Record<string, unknown> = Object.create(null)
  for (const [key, value] of Object.entries(args)) named[key] = boundValue(value)
  return named
}

export function plainStatement(statement: string | SqliteStatement): PlainStatement {
  if (typeof statement === 'string') return { sql: statement, params: [] }
  if (statement === null || typeof statement !== 'object' || typeof statement.sql !== 'string') {
    throw new TypeError('A statement has to be SQL text or an object with a string "sql"')
  }
  return { sql: statement.sql, params: boundArgs(statement.args) }
}

function resultValue(value: unknown): SqliteValue {
  if (value instanceof Uint8Array) {
    const copy = new Uint8Array(value.byteLength)
    copy.set(value)
    return copy.buffer
  }
  return value as SqliteValue
}

export function rowsResult(rows: Record<string, unknown>[]): SqliteResultSet {
  const converted = rows.map(row => {
    const out: Record<string, SqliteValue> = {}
    for (const key of Object.keys(row)) {
      Object.defineProperty(out, key, {
        value: resultValue(row[key]),
        enumerable: true,
        writable: true,
        configurable: true,
      })
    }
    return out
  })
  const [first] = converted
  const columns = first === undefined ? [] : Object.keys(first)
  return {
    columns,
    columnTypes: columns.map(() => ''),
    rows: converted,
    rowsAffected: 0,
  }
}

export function changesResult(changes: number, lastInsertRowId: number | bigint): SqliteResultSet {
  return {
    columns: [],
    columnTypes: [],
    rows: [],
    rowsAffected: changes,
    lastInsertRowid: BigInt(lastInsertRowId),
  }
}

export function returningResult(rows: Record<string, unknown>[]): SqliteResultSet {
  return { ...rowsResult(rows), rowsAffected: rows.length }
}

export function emptyResult(): SqliteResultSet {
  return { columns: [], columnTypes: [], rows: [], rowsAffected: 0 }
}
