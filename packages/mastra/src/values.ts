import type { SqliteInArgs, SqliteResultSet, SqliteStatement, SqliteValue } from '@mastra/libsql'
import { scanSql } from './sql-scan.js'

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

function usesOnlyAnonymousParameters(sql: string): boolean {
  let anonymous = true
  scanSql(sql, token => {
    if (token.kind === 'parameter' && token.text !== '?') anonymous = false
    return !anonymous
  })
  return anonymous
}

function parameterPosition(text: string, highest: number, names: Map<string, number>): number {
  if (text === '?') return highest + 1
  if (text.startsWith('?')) return Number(text.slice(1))
  const known = names.get(text)
  if (known !== undefined) return known
  names.set(text, highest + 1)
  return highest + 1
}

function inAppearanceOrder(sql: string, args: unknown[]): PlainStatement {
  if (usesOnlyAnonymousParameters(sql)) return { sql, params: args }
  const names = new Map<string, number>()
  const params: unknown[] = []
  let highest = 0
  let rewritten = ''
  let copied = 0
  scanSql(sql, token => {
    if (token.kind !== 'parameter') return false
    const position = parameterPosition(token.text, highest, names)
    if (!Number.isSafeInteger(position) || position < 1 || position > args.length) {
      throw new RangeError(`The statement binds ${token.text}, and only ${args.length} arguments were given`)
    }
    highest = Math.max(highest, position)
    rewritten += `${sql.slice(copied, token.start)}?`
    copied = token.end
    params.push(args[position - 1])
    return false
  })
  if (highest !== args.length) {
    throw new RangeError(`The statement binds ${highest} parameters, and ${args.length} arguments were given`)
  }
  return { sql: rewritten + sql.slice(copied), params }
}

export function plainStatement(statement: string | SqliteStatement): PlainStatement {
  if (typeof statement === 'string') return { sql: statement, params: [] }
  if (statement === null || typeof statement !== 'object' || typeof statement.sql !== 'string') {
    throw new TypeError('A statement has to be SQL text or an object with a string "sql"')
  }
  const params = boundArgs(statement.args)
  return Array.isArray(params) ? inAppearanceOrder(statement.sql, params) : { sql: statement.sql, params }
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
