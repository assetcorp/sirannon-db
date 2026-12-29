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
 * Holds one entry for a row, with the names that its IDs refer to.
 *
 * @internal
 */
export interface VersionEntry {
  rowId: string
  columnId: number
  /** The bytes of the timestamp, no bytes for a column without a version, or the text of a timestamp in another form. */
  hlc: Uint8Array | string
  /** The node ID that ends the timestamp. */
  hlcNode: string
  /** The node that made the write. */
  nodeId: string
}

/**
 * Identifies the row that ends one range of the table.
 *
 * @internal
 */
export interface VersionPosition {
  tableId: number
  rowId: string
}

/**
 * Describes a range of the table, in key order.
 *
 * @internal
 */
export interface VersionRange {
  /** The row before the range. */
  after: VersionPosition
  /** The last row of the range. */
  through: VersionPosition
}

const LOOKUP_SIZES = [1, 8, 64, 256] as const
const UPSERT_ENTRY = `INSERT INTO ${VERSIONS_TABLE} (table_id, row_id, column_id, hlc, hlc_node_id, node_id)
       VALUES (?, ?, ?, ?, ?, ?)
       ON CONFLICT(table_id, row_id, column_id)
       DO UPDATE SET hlc = excluded.hlc, hlc_node_id = excluded.hlc_node_id, node_id = excluded.node_id`
const DELETE_ENTRY_SQL = `DELETE FROM ${VERSIONS_TABLE} WHERE table_id = ? AND row_id = ? AND column_id = ?`
const IN_RANGE = `(version.table_id, version.row_id) > (?, ?) AND (version.table_id, version.row_id) <= (?, ?)`
const IN_MISSING_TABLE = `version.table_id NOT IN (
         SELECT versioned.id FROM ${VERSION_NAMES_TABLE} AS versioned
         JOIN main.sqlite_schema AS stored ON stored.type = 'table' AND stored.name = versioned.name COLLATE NOCASE
         WHERE versioned.kind = 'table'
       )`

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

const NODE_OF_HLC = `(SELECT stamped.name FROM ${VERSION_NAMES_TABLE} AS stamped WHERE stamped.id = version.hlc_node_id)`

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
  PRIMARY KEY (table_id, row_id, column_id)
) WITHOUT ROWID`)
}

/**
 * Returns every entry of some rows of one table.
 *
 * @param conn - The connection to read through.
 * @param tableId - The table's ID.
 * @param rowIds - The IDs of the rows, as the change log records them.
 * @returns The entries in no particular order.
 * @internal
 */
export async function selectVersionEntries(
  conn: SQLiteConnection,
  tableId: number,
  rowIds: readonly string[],
): Promise<VersionEntry[]> {
  const entries: VersionEntry[] = []
  for (const ids of paddedLookups(rowIds)) {
    const stmt = await trustedStatement(
      conn,
      `SELECT version.row_id AS rowId, version.column_id AS columnId, version.hlc AS hlc,
         coalesce(stamped.name, '') AS hlcNode, coalesce(writer.name, '') AS nodeId
       FROM ${VERSIONS_TABLE} AS version
       LEFT JOIN ${VERSION_NAMES_TABLE} AS stamped ON stamped.id = version.hlc_node_id
       LEFT JOIN ${VERSION_NAMES_TABLE} AS writer ON writer.id = version.node_id
       WHERE version.table_id = ? AND version.row_id IN (${ids.map(() => '?').join(', ')})`,
    )
    for (const row of await stmt.all<VersionEntry & { columnId: number | bigint }>(tableId, ...ids)) {
      entries.push({ ...row, columnId: Number(row.columnId) })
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
 * Deletes every entry stamped later than one timestamp.
 *
 * @param conn - The writer connection.
 * @param hlc - The timestamp as text.
 * @returns A promise that settles once SQLite has deleted the entries.
 * @internal
 */
export async function deleteVersionsAfterHlc(conn: SQLiteConnection, hlc: string): Promise<void> {
  const stmt = await conn.prepare(
    `DELETE FROM ${VERSIONS_TABLE} AS version WHERE version.hlc != x'' AND ${hlcTextSql('version', NODE_OF_HLC)} > ?`,
  )
  await stmt.run(hlc)
  await conn.exec(
    `DELETE FROM ${VERSIONS_TABLE} AS version WHERE version.hlc = x'' AND NOT EXISTS (
       SELECT 1 FROM ${VERSIONS_TABLE} AS entry WHERE entry.table_id = version.table_id
         AND entry.row_id = version.row_id AND entry.column_id = ${ROW_ENTRY}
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

/**
 * Returns the last row among the next entries in key order, so that a caller can go through the table in ranges of a
 * bounded size.
 *
 * @param conn - The connection to read through.
 * @param after - The row that ended the previous range.
 * @param entries - The most entries to include.
 * @returns The row that ends the range, or `null` when the table holds no row after `after`.
 * @internal
 */
export async function selectVersionRangeEnd(
  conn: SQLiteConnection,
  after: VersionPosition,
  entries: number,
): Promise<VersionPosition | null> {
  const stmt = await conn.prepare(
    `SELECT tableId, rowId FROM (
       SELECT table_id AS tableId, row_id AS rowId FROM ${VERSIONS_TABLE}
       WHERE (table_id, row_id) > (?, ?) ORDER BY table_id, row_id LIMIT ?
     ) ORDER BY tableId DESC, rowId DESC LIMIT 1`,
  )
  const row = await stmt.get<{ tableId: number | bigint; rowId: string }>(after.tableId, after.rowId, entries)
  return row === undefined ? null : { tableId: Number(row.tableId), rowId: row.rowId }
}

/**
 * Returns the rows of a range that hold the version of a delete together with a version that can be older. The bytes of
 * two timestamps from different nodes can be equal, so the caller compares their text.
 *
 * @param conn - The connection to read through.
 * @param range - The rows to look through.
 * @returns The table and the ID of each row.
 * @internal
 */
export async function selectDeletedRowsWithVersions(
  conn: SQLiteConnection,
  range: VersionRange,
): Promise<{ tableName: string; rowId: string }[]> {
  const stmt = await conn.prepare(
    `SELECT versioned.name AS tableName, version.row_id AS rowId FROM ${VERSIONS_TABLE} AS version
       CROSS JOIN ${VERSION_NAMES_TABLE} AS versioned ON versioned.id = version.table_id
     WHERE ${IN_RANGE} AND version.column_id = ${DELETE_ENTRY} AND EXISTS (
       SELECT 1 FROM ${VERSIONS_TABLE} AS entry WHERE entry.table_id = version.table_id
         AND entry.row_id = version.row_id AND entry.column_id >= ${ROW_ENTRY}
         AND entry.hlc > x'' AND entry.hlc <= version.hlc
     )`,
  )
  return stmt.all<{ tableName: string; rowId: string }>(...rangeValues(range))
}

/**
 * Returns the rows of one table for which {@link selectDeletedRowsWithVersions} looks.
 *
 * @param conn - The connection to read through.
 * @param tableId - The table's ID.
 * @returns The ID of each row.
 * @internal
 */
export async function selectDeletedRowIdsWithVersions(conn: SQLiteConnection, tableId: number): Promise<string[]> {
  const stmt = await conn.prepare(
    `SELECT version.row_id AS rowId FROM ${VERSIONS_TABLE} AS version
     WHERE version.table_id = ? AND version.column_id = ${DELETE_ENTRY} AND EXISTS (
       SELECT 1 FROM ${VERSIONS_TABLE} AS entry WHERE entry.table_id = version.table_id
         AND entry.row_id = version.row_id AND entry.column_id >= ${ROW_ENTRY}
         AND entry.hlc > x'' AND entry.hlc <= version.hlc
     )`,
  )
  return (await stmt.all<{ rowId: string }>(tableId)).map(({ rowId }) => rowId)
}

/**
 * Returns whether a range holds an entry of a table that the database does not hold, stamped before a timestamp.
 *
 * @param conn - The connection to read through.
 * @param range - The rows to look through.
 * @param beforeHlc - The timestamp as text, or `null` for an entry with any timestamp.
 * @returns `true` when the range holds such an entry.
 * @internal
 */
export async function selectVersionOfMissingTableExists(
  conn: SQLiteConnection,
  range: VersionRange,
  beforeHlc: string | null,
): Promise<boolean> {
  const stmt = await conn.prepare(
    `SELECT 1 AS present FROM ${VERSIONS_TABLE} AS version WHERE ${inMissingTable(beforeHlc)} LIMIT 1`,
  )
  return (await stmt.get(...rangeValues(range), ...(beforeHlc === null ? [] : [beforeHlc]))) !== undefined
}

/**
 * Deletes the entries for which {@link selectVersionOfMissingTableExists} looks.
 *
 * @param conn - The writer connection.
 * @param range - The rows to look through.
 * @param beforeHlc - The timestamp as text, or `null` for an entry with any timestamp.
 * @returns A promise that settles once SQLite has deleted the entries.
 * @internal
 */
export async function deleteVersionsOfMissingTables(
  conn: SQLiteConnection,
  range: VersionRange,
  beforeHlc: string | null,
): Promise<void> {
  const stmt = await conn.prepare(`DELETE FROM ${VERSIONS_TABLE} AS version WHERE ${inMissingTable(beforeHlc)}`)
  await stmt.run(...rangeValues(range), ...(beforeHlc === null ? [] : [beforeHlc]))
}

function inMissingTable(beforeHlc: string | null): string {
  const stampedBefore = beforeHlc === null ? '' : ` AND ${hlcTextSql('version', NODE_OF_HLC)} < ?`
  return `${IN_RANGE} AND ${IN_MISSING_TABLE}${stampedBefore}`
}

function rangeValues({ after, through }: VersionRange): unknown[] {
  return [after.tableId, after.rowId, through.tableId, through.rowId]
}
