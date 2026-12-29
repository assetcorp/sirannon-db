import type { SQLiteConnection } from '../driver/types.js'
import { COLUMN_VERSIONS_TABLE } from '../internal-tables.js'
import { type EarlierVersionsTable, ROW_TOMBSTONE_COLUMN, type VersionedRow } from './column-versions-table.js'

/**
 * Describes a table rename that the change log holds.
 *
 * @internal
 */
export interface TableRename {
  from: string
  to: string
  /** The timestamp of the rename. */
  hlc: string
}

/**
 * Describes a range of the table of column versions, in key order.
 *
 * @internal
 */
export interface ColumnVersionRange {
  /** The row before the range. */
  after: VersionedRow
  /** The last row of the range. */
  through: VersionedRow
  /** The earliest timestamp in the change log, or `null` when the log holds no stamped change. */
  oldestLoggedHlc: string | null
}

/**
 * Returns the last row among the next entries in key order, so that a caller can go through the table in ranges of a
 * bounded size.
 *
 * @param conn - The connection to read the table through.
 * @param after - The row that ended the previous range.
 * @param entries - The most entries to include.
 * @returns The row that ends the range, or `null` when the table holds no row after `after`.
 * @internal
 */
export async function selectColumnVersionRangeEnd(
  conn: SQLiteConnection,
  after: VersionedRow,
  entries: number,
): Promise<VersionedRow | null> {
  const stmt = await conn.prepare(
    `SELECT tableName, rowId FROM (
       SELECT table_name AS tableName, row_id AS rowId FROM ${COLUMN_VERSIONS_TABLE}
       WHERE (table_name, row_id) > (?, ?) ORDER BY table_name, row_id LIMIT ?
     ) ORDER BY tableName DESC, rowId DESC LIMIT 1`,
  )
  return (await stmt.get<VersionedRow>(after.tableName, after.rowId, entries)) ?? null
}

/**
 * Returns whether a range holds an entry that {@link deleteObsoleteColumnVersions} would delete.
 *
 * @param conn - The connection to read the table through.
 * @param range - The rows to look through.
 * @returns `true` when the range holds such an entry.
 * @internal
 */
export async function selectObsoleteColumnVersionExists(
  conn: SQLiteConnection,
  range: ColumnVersionRange,
): Promise<boolean> {
  const { condition, values } = obsoleteVersions(range)
  const stmt = await conn.prepare(
    `SELECT 1 AS present FROM ${COLUMN_VERSIONS_TABLE} AS version WHERE ${condition} LIMIT 1`,
  )
  return (await stmt.get(...values)) !== undefined
}

/**
 * Deletes each column version of a range that is older than the latest delete of its row, once the change log holds no
 * change as early as that delete. It also deletes each entry of a table that the database does not hold, once the log
 * holds no change as early as the entry. The entry that records a row's delete stays for as long as the table exists.
 *
 * @param conn - The writer connection.
 * @param range - The rows to look through.
 * @returns A promise that settles once SQLite has deleted the entries.
 * @internal
 */
export async function deleteObsoleteColumnVersions(conn: SQLiteConnection, range: ColumnVersionRange): Promise<void> {
  const { condition, values } = obsoleteVersions(range)
  const stmt = await conn.prepare(`DELETE FROM ${COLUMN_VERSIONS_TABLE} AS version WHERE ${condition}`)
  await stmt.run(...values)
}

/**
 * Deletes the column versions that a table's rename left behind for the rows that were deleted before it, once the
 * change log loses that rename. The log holds those deletes under the earlier name, while the versions moved to the
 * new one.
 *
 * @param conn - The writer connection.
 * @param versions - The table that holds the versions.
 * @param rename - The table's names before and after the rename, and the timestamp of the rename.
 * @returns A promise that settles once SQLite has deleted the entries.
 * @internal
 */
export async function deleteColumnVersionsBeforeTableRename(
  conn: SQLiteConnection,
  versions: EarlierVersionsTable,
  rename: TableRename,
): Promise<void> {
  const leftUnderEarlierName = await conn.prepare(
    `DELETE FROM ${versions} WHERE table_name = ? AND NOT EXISTS (
       SELECT 1 FROM main.sqlite_schema WHERE type = 'table' AND name = ? COLLATE NOCASE
     )`,
  )
  await leftUnderEarlierName.run(rename.from, rename.from)
  const precedingDeletes = await conn.prepare(
    `DELETE FROM ${versions} AS version
     WHERE version.table_name = ? AND version.column_name > '${ROW_TOMBSTONE_COLUMN}' AND version.hlc < (
       SELECT deleted.hlc FROM ${versions} AS deleted
       WHERE deleted.table_name = version.table_name AND deleted.row_id = version.row_id
         AND deleted.column_name = '${ROW_TOMBSTONE_COLUMN}' AND deleted.hlc <= ?
     )`,
  )
  await precedingDeletes.run(rename.to, rename.hlc)
}

function obsoleteVersions({ after, through, oldestLoggedHlc }: ColumnVersionRange) {
  const logged = oldestLoggedHlc === null ? [] : [oldestLoggedHlc]
  const precedesLog = (hlc: string) => (oldestLoggedHlc === null ? '' : ` AND ${hlc} < ?`)
  const condition = `(version.table_name, version.row_id) > (?, ?) AND (version.table_name, version.row_id) <= (?, ?)
       AND (
         (version.column_name > '${ROW_TOMBSTONE_COLUMN}' AND version.hlc < (
           SELECT deleted.hlc FROM ${COLUMN_VERSIONS_TABLE} AS deleted
           WHERE deleted.table_name = version.table_name AND deleted.row_id = version.row_id
             AND deleted.column_name = '${ROW_TOMBSTONE_COLUMN}'${precedesLog('deleted.hlc')}
         ))
         OR (version.table_name COLLATE NOCASE NOT IN (
           SELECT name FROM main.sqlite_schema WHERE type = 'table'
         )${precedesLog('version.hlc')})
       )`
  return { condition, values: [after.tableName, after.rowId, through.tableName, through.rowId, ...logged, ...logged] }
}
