import { pkRef } from '../cdc/conflict-sql.js'
import type { SQLiteConnection } from '../driver/types.js'
import { trustedStatement } from '../prepared-statements.js'
import { availableRowidAliases, escId } from '../sql-identifiers.js'
import { primaryKeyColumns, TABLE_XINFO_HIDDEN, tableColumnsWithGenerated } from '../system-catalog/sqlite-catalog.js'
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
  const key = { columns, aliases, captured, real }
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
  ).get<{ id: string }>(...match.columns.map(col => image[col]))
  return existing?.id ?? null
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
  const values: unknown[] = raw ? [raw] : []
  const terms = columns.map(col => {
    const value = before[col]
    if (raw && typeof value === 'number') {
      values.push(`$."${col}"`)
      return 'CAST(json_extract(image, ?) AS TEXT)'
    }
    values.push(typeof value === 'number' && Number.isSafeInteger(value) && !key.real.has(col) ? BigInt(value) : value)
    return key.real.has(col) && typeof value === 'number' ? 'CAST(CAST(? AS REAL) AS TEXT)' : 'CAST(? AS TEXT)'
  })
  const sql =
    (raw ? 'WITH original(image) AS (VALUES (?)) ' : '') +
    `SELECT ${terms.join(" || '-' || ")} AS id` +
    (raw ? ' FROM original' : '')
  const record = await (await tx.prepare(sql)).get<{ id: string | null }>(...values)
  return record?.id ?? rowId
}

/**
 * Returns the values that identify the row before a change. A delete without `oldData` identifies its row by
 * `primaryKey`.
 *
 * @param change - The incoming row change.
 * @param key - The table's key.
 * @returns The lookup image, including a signed 64-bit rowid for a keyless table.
 * @throws {@link BatchValidationError} when a delete has no `oldData` and its `primaryKey` lacks a key column, or when
 * the `rowId` of a keyless table's row is no signed 64-bit integer.
 * @internal
 */
export function lookupData(change: ReplicationChange, key: RowKey): Row {
  if (!key.aliases.length) {
    if (change.operation !== 'delete' || change.oldData) return change.oldData ?? change.newData ?? {}
    const missing = key.columns.find(column => !Object.hasOwn(change.primaryKey, column))
    if (missing !== undefined)
      throw new BatchValidationError(
        `A delete from table '${change.table}' has no old row, and its primaryKey lacks the key column '${missing}'`,
      )
    return change.primaryKey
  }
  if (!/^-?(?:0|[1-9]\d{0,18})$/.test(change.rowId)) throw new BatchValidationError('Invalid SQLite rowid')
  const rowid = BigInt(change.rowId)
  if (BigInt.asIntN(64, rowid) !== rowid)
    throw new BatchValidationError('SQLite rowid is outside the signed 64-bit range')
  return { [key.aliases[0]]: rowid }
}
