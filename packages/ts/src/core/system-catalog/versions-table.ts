import type { SQLiteConnection } from '../driver/types.js'
import { VERSION_NAMES_TABLE, VERSIONS_TABLE } from '../internal-tables.js'
import { trustedStatement } from '../prepared-statements.js'
import { runForEach } from './batched-statement.js'

/**
 * The column ID of the entry that holds the version of every column without a separate entry.
 *
 * @internal
 */
export const ROW_ENTRY = 0

/**
 * The column ID of the entry that holds the version of a row's latest delete.
 *
 * @internal
 */
export const DELETE_ENTRY = -1

/**
 * Holds one entry for a row, as the table stores it.
 *
 * @internal
 */
export interface VersionEntry {
  rowId: string
  columnId: number
  /** The bytes of the timestamp, no bytes for a column without a version, or the text of a timestamp in another form. */
  hlc: Uint8Array | string
  /** The ID of the node that ends the timestamp. */
  hlcNode: number
  /** The ID of the node behind the write. */
  node: number
  /** In a row's entry, the highest ID among the columns that share its version, and 0 in every other entry. */
  lastColumnId: number
}

const LOOKUP_SIZES = [1, 8, 64, 256] as const
const UPSERT_ENTRY = `INSERT INTO ${VERSIONS_TABLE} (table_id, row_id, column_id, hlc, hlc_node_id, node_id, last_column_id)
       VALUES (?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(table_id, row_id, column_id)
       DO UPDATE SET hlc = excluded.hlc, hlc_node_id = excluded.hlc_node_id, node_id = excluded.node_id,
         last_column_id = excluded.last_column_id`
const DELETE_ENTRY_SQL = `DELETE FROM ${VERSIONS_TABLE} WHERE table_id = ? AND row_id = ? AND column_id = ?`

/**
 * Returns the SQL expression for the text form of an entry's timestamp.
 *
 * @param version - The alias of the table of versions in the statement.
 * @param hlcNode - The expression for the node ID that ends the timestamp.
 * @returns The expression.
 * @internal
 */
export function hlcTextSql(version: string, hlcNode: string): string {
  const wallClock = `lower(hex(substr(${version}.hlc, 1, 6)))`
  const counter = `lower(hex(substr(${version}.hlc, 7)))`
  return `CASE typeof(${version}.hlc) WHEN 'text' THEN ${version}.hlc ELSE ${wallClock} || '-' || ${counter} || '-' || ${hlcNode} END`
}

/**
 * Returns the SQL expression for the node ID that ends an entry's timestamp.
 *
 * @param version - The alias of the table of versions in the statement.
 * @returns The expression.
 * @internal
 */
export function hlcNodeSql(version: string): string {
  return `(SELECT stamped.name FROM ${VERSION_NAMES_TABLE} AS stamped WHERE stamped.id = ${version}.hlc_node_id)`
}

const LATER_THAN_STORED = `${VERSIONS_TABLE}.hlc = x'' OR CASE
         WHEN typeof(excluded.hlc) = 'blob' AND typeof(${VERSIONS_TABLE}.hlc) = 'blob' AND excluded.hlc != ${VERSIONS_TABLE}.hlc
         THEN excluded.hlc > ${VERSIONS_TABLE}.hlc
         ELSE ${hlcTextSql('excluded', hlcNodeSql('excluded'))} > ${hlcTextSql(VERSIONS_TABLE, hlcNodeSql(VERSIONS_TABLE))}
       END`

/**
 * Creates the table that holds the version of each row, and of each column whose version differs from it, where the
 * table is missing.
 *
 * @param conn - The writer connection.
 * @returns A promise that settles once the table exists.
 * @internal
 */
export async function ensureVersionsTable(conn: SQLiteConnection): Promise<void> {
  await conn.exec(`
CREATE TABLE IF NOT EXISTS "${VERSIONS_TABLE}" (
  table_id INTEGER NOT NULL,
  row_id TEXT NOT NULL,
  column_id INTEGER NOT NULL,
  hlc BLOB NOT NULL,
  hlc_node_id INTEGER NOT NULL,
  node_id INTEGER NOT NULL,
  last_column_id INTEGER NOT NULL,
  PRIMARY KEY (table_id, row_id, column_id)
) WITHOUT ROWID`)
}

/**
 * Returns the entries of some rows of one table.
 *
 * @param conn - The connection to read through.
 * @param tableId - The table's ID.
 * @param rowIds - The IDs of the rows, as the change log records them.
 * @param notBefore - The bytes of a timestamp, to return only the entry of each row, and only from that timestamp on
 * or with a timestamp in another form. `null` returns every entry.
 * @returns The entries in no particular order.
 * @internal
 */
export async function selectVersionEntries(
  conn: SQLiteConnection,
  tableId: number,
  rowIds: readonly string[],
  notBefore: Uint8Array | null,
): Promise<VersionEntry[]> {
  const entries: VersionEntry[] = []
  const inSet = notBefore === null ? '' : ` AND column_id = ${ROW_ENTRY} AND (hlc >= ? OR typeof(hlc) = 'text')`
  const bounds = notBefore === null ? [] : [notBefore]
  for (const ids of paddedLookups(rowIds)) {
    const stmt = await trustedStatement(
      conn,
      `SELECT row_id AS rowId, column_id AS columnId, hlc AS hlc, hlc_node_id AS hlcNode, node_id AS node,
         last_column_id AS lastColumnId
       FROM ${VERSIONS_TABLE}
       WHERE table_id = ? AND row_id IN (${ids.map(() => '?').join(', ')})${inSet}`,
    )
    for (const entry of await stmt.all<VersionEntry>(tableId, ...ids, ...bounds)) {
      entry.columnId = Number(entry.columnId)
      entry.hlcNode = Number(entry.hlcNode)
      entry.node = Number(entry.node)
      entry.lastColumnId = Number(entry.lastColumnId)
      entries.push(entry)
    }
  }
  return entries
}

/**
 * Splits a list of row IDs into lists of a few fixed sizes, so that a connection reuses its prepared statements. Each
 * list repeats its last ID up to the next size.
 *
 * @param rowIds - The IDs to look up.
 * @returns The lists.
 * @internal
 */
export function paddedLookups(rowIds: readonly string[]): string[][] {
  const largest = LOOKUP_SIZES[LOOKUP_SIZES.length - 1]
  const lookups: string[][] = []
  for (let from = 0; from < rowIds.length; from += largest) {
    const ids = rowIds.slice(from, from + largest)
    const size = LOOKUP_SIZES.find(candidate => candidate >= ids.length) ?? largest
    const last = ids[ids.length - 1]
    while (ids.length < size) ids.push(last)
    lookups.push(ids)
  }
  return lookups
}

/**
 * Writes some entries, and replaces those that exist.
 *
 * @param conn - The writer connection.
 * @param entries - The values of each entry in the order of the table's columns.
 * @returns A promise that settles once SQLite has written the entries.
 * @internal
 */
export function upsertVersionEntries(conn: SQLiteConnection, entries: readonly unknown[][]): Promise<void> {
  return runForEach(conn, UPSERT_ENTRY, entries)
}

/**
 * Writes some entries, and replaces an existing entry only when its timestamp is earlier.
 *
 * @param conn - The writer connection.
 * @param entries - The values of each entry in the order of the table's columns.
 * @returns A promise that settles after the write.
 * @internal
 */
export function upsertLaterVersionEntries(conn: SQLiteConnection, entries: readonly unknown[][]): Promise<void> {
  return runForEach(conn, `${UPSERT_ENTRY} WHERE ${LATER_THAN_STORED}`, entries)
}

/**
 * Deletes some entries.
 *
 * @param conn - The writer connection.
 * @param keys - The table ID, the row ID, and the column ID of each entry.
 * @returns A promise that settles once SQLite has deleted the entries.
 * @internal
 */
export function deleteVersionEntries(conn: SQLiteConnection, keys: readonly unknown[][]): Promise<void> {
  return runForEach(conn, DELETE_ENTRY_SQL, keys)
}

/**
 * Returns the latest timestamp that the table holds in its byte form.
 *
 * @param conn - The connection to read through.
 * @returns The timestamp as text, or `null` when the table holds none.
 * @internal
 */
export async function selectMaxVersionHlc(conn: SQLiteConnection): Promise<string | null> {
  const stmt = await conn.prepare(
    `SELECT ${hlcTextSql('version', 'stamped.name')} AS hlc FROM ${VERSIONS_TABLE} AS version
       JOIN ${VERSION_NAMES_TABLE} AS stamped ON stamped.id = version.hlc_node_id
     WHERE typeof(version.hlc) = 'blob' AND version.hlc > x'' ORDER BY version.hlc DESC, stamped.name DESC LIMIT 1`,
  )
  return (await stmt.get<{ hlc: string }>())?.hlc ?? null
}

/**
 * Removes every version with a later timestamp than the one given. A column whose version it removes has no version
 * afterwards, even in a row whose entry has an earlier timestamp.
 *
 * @param conn - The writer connection.
 * @param hlc - The timestamp as text.
 * @returns A promise that settles once SQLite has deleted the entries.
 * @internal
 */
export async function deleteVersionsAfterHlc(conn: SQLiteConnection, hlc: string): Promise<void> {
  const later = `version.hlc != x'' AND ${hlcTextSql('version', hlcNodeSql('version'))} > ?`
  const columns = await conn.prepare(
    `UPDATE ${VERSIONS_TABLE} AS version SET hlc = x'', hlc_node_id = 0, node_id = 0
     WHERE version.column_id > ${ROW_ENTRY} AND ${later}`,
  )
  await columns.run(hlc)
  const rows = await conn.prepare(
    `DELETE FROM ${VERSIONS_TABLE} AS version WHERE version.column_id <= ${ROW_ENTRY} AND ${later}`,
  )
  await rows.run(hlc)
  await conn.exec(
    `DELETE FROM ${VERSIONS_TABLE} AS version WHERE version.hlc = x'' AND NOT EXISTS (
       SELECT 1 FROM ${VERSIONS_TABLE} AS entry WHERE entry.table_id = version.table_id
         AND entry.row_id = version.row_id AND entry.column_id = ${ROW_ENTRY}
         AND entry.last_column_id >= version.column_id
     )`,
  )
}

/**
 * Deletes every entry.
 *
 * @param conn - The writer connection.
 * @returns A promise that settles once SQLite has deleted the entries.
 * @internal
 */
export async function deleteVersions(conn: SQLiteConnection): Promise<void> {
  await conn.exec(`DELETE FROM ${VERSIONS_TABLE}`)
}

/**
 * Returns whether any row of one table has an entry.
 *
 * @param conn - The connection to read through.
 * @param tableId - The table's ID.
 * @returns `true` when a row of that table has an entry.
 * @internal
 */
export async function selectVersionOfTableExists(conn: SQLiteConnection, tableId: number): Promise<boolean> {
  const stmt = await trustedStatement(conn, `SELECT 1 AS present FROM ${VERSIONS_TABLE} WHERE table_id = ? LIMIT 1`)
  return (await stmt.get(tableId)) !== undefined
}

/**
 * Deletes every entry of one table.
 *
 * @param conn - The writer connection.
 * @param tableId - The table's ID.
 * @returns A promise that settles once SQLite has deleted the entries.
 * @internal
 */
export async function deleteVersionsOfTable(conn: SQLiteConnection, tableId: number): Promise<void> {
  const stmt = await trustedStatement(conn, `DELETE FROM ${VERSIONS_TABLE} WHERE table_id = ?`)
  await stmt.run(tableId)
}

/**
 * Deletes every separate entry of one column.
 *
 * @param conn - The writer connection.
 * @param tableId - The ID of the column's table.
 * @param columnId - The column's ID.
 * @returns A promise that settles once SQLite has deleted the entries.
 * @internal
 */
export async function deleteVersionsOfColumn(conn: SQLiteConnection, tableId: number, columnId: number): Promise<void> {
  const stmt = await trustedStatement(conn, `DELETE FROM ${VERSIONS_TABLE} WHERE table_id = ? AND column_id = ?`)
  await stmt.run(tableId, columnId)
}
