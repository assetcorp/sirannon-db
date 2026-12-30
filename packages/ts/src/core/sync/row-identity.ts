import { pkRef } from '../cdc/conflict-sql.js'
import type { SQLiteConnection } from '../driver/types.js'
import { trustedStatement } from '../prepared-statements.js'
import { availableRowidAliases, escId } from '../sql-identifiers.js'
import { selectTableIsStrict } from '../system-catalog/schema-objects.js'
import {
  primaryKeyColumns,
  TABLE_XINFO_HIDDEN,
  tableColumnsWithGenerated,
  textAffinityColumns,
} from '../system-catalog/sqlite-catalog.js'
import { canonicaliseForChecksum } from './canonicalise.js'
import { BatchValidationError } from './errors.js'
import type { ReplicationChange } from './types.js'

type Row = Record<string, unknown>

interface KeyMatch {
  columns: string[]
  predicate: string
}

/** Describes the columns and SQLite storage types that identify a row in the current schema. @internal */
export interface RowKey {
  columns: string[]
  aliases: string[]
  /** The columns that change capture records. */
  captured: string[]
  match?: KeyMatch
  real: Set<string>
  numeric: Set<string>
  /** The columns in which SQLite stores 7 and 7.0 as different types. */
  untyped: Set<string>
  /** The columns in which SQLite stores a number as the text of its digits. */
  text: Set<string>
}

/**
 * Reads a table's key through the connection that applies its changes.
 *
 * @param tx - The writer connection.
 * @param table - The table to inspect.
 * @param keys - The keys read since the last schema change.
 * @returns The key and the aliases through which SQLite exposes a hidden rowid.
 * @internal
 */
export async function declaredKey(tx: SQLiteConnection, table: string, keys?: Map<string, RowKey>): Promise<RowKey> {
  const cached = keys?.get(table)
  if (cached) return cached
  const info = await tableColumnsWithGenerated(tx, table)
  const columns = primaryKeyColumns(info)
  const aliases = columns.length ? [] : availableRowidAliases(info.map(col => col.name))
  if (!columns.length && !aliases.length)
    columns.push(info.find(col => col.name.toLowerCase() === 'rowid')?.name ?? 'rowid')
  const real = new Set(
    info
      .filter(col => !/INT|CHAR|CLOB|TEXT|BLOB/i.test(col.type) && /REAL|FLOA|DOUB/i.test(col.type))
      .map(col => col.name),
  )
  const captured = info.filter(col => col.hidden === TABLE_XINFO_HIDDEN.ordinary).map(col => col.name)
  const isAny = (type: string) => /^ANY$/i.test(type)
  const anyKeepsText = info.some(col => isAny(col.type)) && (await selectTableIsStrict(tx, table))
  const numeric = new Set(
    info
      .filter(col => /INT/i.test(col.type) || !/^$|CHAR|CLOB|TEXT|BLOB|REAL|FLOA|DOUB/i.test(col.type))
      .filter(col => !anyKeepsText || !isAny(col.type))
      .map(col => col.name),
  )
  const untyped = new Set(
    info
      .filter(col => !/INT|CHAR|CLOB|TEXT/i.test(col.type))
      .filter(col => /^$|BLOB/i.test(col.type) || (anyKeepsText && isAny(col.type)))
      .map(col => col.name),
  )
  const key = { columns, aliases, captured, real, numeric, untyped, text: textAffinityColumns(info) }
  keys?.set(table, key)
  return key
}

/**
 * Returns a lookup predicate that uses the same collation as each part of the primary key.
 *
 * @param tx - The writer applying the change.
 * @param key - The key in the current schema.
 * @param table - The table to search.
 * @returns The predicate and its binding columns in index order, including repeated columns.
 * @internal
 */
export async function rowKeyMatch(tx: SQLiteConnection, key: RowKey, table: string): Promise<KeyMatch> {
  if (key.match) return key.match
  let parts: { name: string; coll: string | null }[] = []
  if (key.columns.length) {
    const stmt = await trustedStatement(
      tx,
      `SELECT k.name, k.coll FROM pragma_index_list(?) AS i
       JOIN pragma_index_xinfo(i.name) AS k WHERE i.origin = 'pk' AND k.key = 1 ORDER BY k.seqno`,
    )
    parts = await stmt.all<{ name: string; coll: string }>(table)
  }
  if (parts.length === 0) {
    const columns = key.columns.length ? key.columns : key.aliases.slice(0, 1)
    parts = columns.map(name => ({ name, coll: null }))
  }
  key.match = {
    columns: parts.map(part => part.name),
    predicate: parts
      .map(part => {
        const collation = part.coll === null ? '' : ` COLLATE "${escId(part.coll)}"`
        return `"${escId(part.name)}"${collation} = ?`
      })
      .join(' AND '),
  }
  return key.match
}

/**
 * Compares the declared key values in two row images.
 *
 * @param columns - The key columns in schema order.
 * @param a - The first image.
 * @param b - The second image.
 * @returns Whether every key value matches.
 * @internal
 */
export function sameKey(columns: string[], a: Row, b: Row): boolean {
  return columns.every(col => canonicaliseForChecksum(a[col]) === canonicaliseForChecksum(b[col]))
}

/**
 * Reads the exact text that SQLite uses for an existing row's key, including its stored case.
 *
 * @param tx - The writer applying the change.
 * @param key - The key in the current schema.
 * @param table - The table to search.
 * @param image - The row image used for lookup.
 * @returns The stored identity, or null when the row is absent.
 * @internal
 */
export async function storedRowId(
  tx: SQLiteConnection,
  key: RowKey,
  table: string,
  image: Row,
): Promise<string | null> {
  const source = `"${escId(table)}"`
  const match = await rowKeyMatch(tx, key, table)
  const existing = await (
    await tx.prepare(`SELECT CAST(${pkRef(key.columns, source)} AS TEXT) AS id FROM ${source} WHERE ${match.predicate}`)
  ).get<{ id: string }>(...match.columns.map(col => keyBinding(image[col])))
  return existing?.id ?? null
}

/**
 * Returns the value that a write or a lookup binds for one key value. A whole number binds as an integer, so that SQLite
 * stores it in a text key and compares it with one by the same digits.
 *
 * @param value - The key value.
 * @returns The value to bind.
 * @internal
 */
export function keyBinding(value: unknown): unknown {
  return typeof value === 'number' && Number.isSafeInteger(value) ? BigInt(value) : value
}

/**
 * Returns the recorded identity of a row before a key update.
 *
 * @param tx - The connection applying the update.
 * @param key - The key in the schema at the update.
 * @param table - The changed table.
 * @param before - The old row.
 * @param after - The new row.
 * @param rowId - The identity recorded for the new row.
 * @param raw - The original JSON image when the primary stamps its log.
 * @returns The identity that SQLite stores for the old key.
 * @internal
 */
export async function previousRowId(
  tx: SQLiteConnection,
  key: RowKey,
  table: string,
  before: Row | null,
  after: Row | null,
  rowId: string,
  raw?: string | null,
): Promise<string> {
  const { columns } = key
  if (!before || !after || sameKey(columns, before, after)) return rowId
  if (!raw) {
    const existing = await storedRowId(tx, key, table, before)
    if (existing !== null) return existing
  }
  return (await imageRowId(tx, key, before, raw)) ?? rowId
}

async function imageRowId(tx: SQLiteConnection, key: RowKey, image: Row, raw?: string | null): Promise<string | null> {
  const values: unknown[] = raw ? [raw] : []
  const terms = key.columns.map(col => {
    const value = image[col]
    if (raw && typeof value === 'number') {
      values.push(`$."${col}"`)
      return 'CAST(json_extract(image, ?) AS TEXT)'
    }
    const real = key.real.has(col)
    values.push(real ? value : keyBinding(value))
    if (typeof value === 'string' && (real || key.numeric.has(col))) {
      const number = `CAST(v AS ${real ? 'REAL' : 'NUMERIC'})`
      return `(SELECT CASE WHEN ${number} = v THEN CAST(${number} AS TEXT) ELSE v END FROM (SELECT ? AS v))`
    }
    return real && typeof value === 'number' ? 'CAST(CAST(? AS REAL) AS TEXT)' : 'CAST(? AS TEXT)'
  })
  const sql =
    (raw ? 'WITH original(image) AS (VALUES (?)) ' : '') +
    `SELECT ${terms.join(" || '-' || ")} AS id` +
    (raw ? ' FROM original' : '')
  const record = await (await tx.prepare(sql)).get<{ id: string | null }>(...values)
  return record?.id ?? null
}

/**
 * Returns the identities of the row that a delete removes, both computed from the row's key, because a device can send
 * a `rowId` that belongs to another row.
 *
 * @param tx - The writer applying the change.
 * @param key - The key in the current schema.
 * @param change - The delete.
 * @param existing - The stored row, or `undefined` when the row is absent.
 * @returns The identity of the key in the change, and the identity under which SQLite stores the row, which differs
 * where the key's collation ignores letter case.
 * @internal
 */
export async function deletedRowIds(
  tx: SQLiteConnection,
  key: RowKey,
  change: ReplicationChange,
  existing: Row | undefined,
): Promise<{ sent: string; stored: string }> {
  if (key.aliases.length) return { sent: change.rowId, stored: change.rowId }
  const image = lookupData(change, key)
  const sent =
    spelledRealColumns(key, image, change.rowId) !== null
      ? change.rowId
      : ((await imageRowId(tx, key, image)) ?? change.rowId)
  if (!existing || spellsRowId(key, existing, sent)) return { sent, stored: sent }
  return { sent, stored: (await storedRowId(tx, key, change.table, image)) ?? sent }
}

function spellsRowId(key: RowKey, row: Row, rowId: string): boolean {
  if (key.columns.some(col => key.untyped.has(col) && isWhole(row[col]))) return false
  return spelledRealColumns(key, row, rowId) !== null
}

/**
 * Returns the key columns in which the source row holds a whole number as a floating-point value, such as 7.0. A decoded
 * image holds the same number for 7 and 7.0, so the function finds the type in the row's identity.
 *
 * @param key - The key in the current schema.
 * @param image - The row whose key values the identity spells.
 * @param rowId - The identity.
 * @returns The columns, or null when the identity spells other values or when SQLite can convert a value of the key.
 * @internal
 */
export function spelledRealColumns(key: RowKey, image: Row, rowId: string): Set<string> | null {
  const reals = new Set<string>()
  let rest = `-${rowId}`
  for (const col of key.columns) {
    const value = image[col]
    if (key.real.has(col) || (!isWhole(value) && (typeof value !== 'string' || key.numeric.has(col)))) return null
    let text = `-${value}`
    if (typeof value === 'number' && key.untyped.has(col) && rest.startsWith(`${text}.0`)) {
      text += '.0'
      reals.add(col)
    }
    if (!rest.startsWith(text)) return null
    rest = rest.slice(text.length)
  }
  return rest === '' ? reals : null
}

function isWhole(value: unknown): boolean {
  return typeof value === 'bigint' || Number.isSafeInteger(value)
}

function isKeyValue(value: unknown): boolean {
  return ['string', 'number', 'bigint'].includes(typeof value) || value instanceof Uint8Array
}

function valueAt(row: Row | null, column: string): unknown {
  return row !== null && Object.hasOwn(row, column) ? row[column] : undefined
}

function deletedKey({ table, oldData, primaryKey }: ReplicationChange, columns: readonly string[]): Row {
  const image: Row = Object.create(null)
  for (const column of columns) {
    const old = valueAt(oldData, column)
    const value = old ?? valueAt(primaryKey, column) ?? old
    if (value === undefined && !Object.hasOwn(primaryKey, column))
      throw new BatchValidationError(`A delete from table '${table}' lacks a value for the key column '${column}'`)
    if (value == null ? !oldData : !isKeyValue(value))
      throw new BatchValidationError(
        `A delete from table '${table}' holds neither text, a number, nor bytes in the key column '${column}'`,
      )
    image[column] = value ?? null
  }
  return image
}

/**
 * Returns the values that identify the row before a change. A delete takes each key value that its `oldData` lacks
 * from its `primaryKey`.
 *
 * @param change - The incoming row change.
 * @param key - The table's key.
 * @returns The lookup image, including a signed 64-bit rowid for a keyless table.
 * @throws {@link BatchValidationError} when both `oldData` and `primaryKey` of a delete lack a key column, or when the
 * `rowId` of a keyless table's row is no signed 64-bit integer.
 * @internal
 */
export function lookupData(change: ReplicationChange, key: RowKey): Row {
  if (!key.aliases.length) {
    if (change.operation === 'delete') return deletedKey(change, key.columns)
    return change.oldData ?? change.newData ?? {}
  }
  if (!/^(?:0|-?[1-9]\d{0,18})$/.test(change.rowId)) throw new BatchValidationError('Invalid SQLite rowid')
  const rowid = BigInt(change.rowId)
  if (BigInt.asIntN(64, rowid) !== rowid)
    throw new BatchValidationError('SQLite rowid is outside the signed 64-bit range')
  return { [key.aliases[0]]: rowid }
}
