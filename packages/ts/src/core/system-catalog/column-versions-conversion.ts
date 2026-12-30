import type { SQLiteConnection } from '../driver/types.js'
import { trustedStatement } from '../prepared-statements.js'
import { runForEach } from './batched-statement.js'
import type { EarlierVersionsTable, VersionedRow } from './column-versions-table.js'
import { paddedLookups } from './versions-table.js'

/**
 * Holds the version of one column, or of a row's delete when the column name is empty.
 *
 * @internal
 */
export interface ColumnVersionEntry {
  rowId: string
  columnName: string
  hlc: string
  nodeId: string
}

/**
 * Returns every column version of some rows of one table.
 *
 * @param conn - The connection to read through.
 * @param versions - The table that holds the versions.
 * @param tableName - The table of the rows.
 * @param rowIds - The IDs of the rows, as the change log records them.
 * @returns The versions in no particular order.
 * @internal
 */
export async function selectColumnVersionsOfRows(
  conn: SQLiteConnection,
  versions: EarlierVersionsTable,
  tableName: string,
  rowIds: readonly string[],
): Promise<ColumnVersionEntry[]> {
  const entries: ColumnVersionEntry[] = []
  for (const ids of paddedLookups(rowIds)) {
    const stmt = await trustedStatement(
      conn,
      `SELECT row_id AS rowId, column_name AS columnName, hlc AS hlc, node_id AS nodeId FROM ${versions}
       WHERE table_name = ? AND row_id IN (${ids.map(() => '?').join(', ')})`,
    )
    for (const entry of await stmt.all<ColumnVersionEntry>(tableName, ...ids)) entries.push(entry)
  }
  return entries
}

/**
 * Deletes every column version of some rows.
 *
 * @param conn - The writer connection.
 * @param versions - The table that holds the versions.
 * @param rows - The rows.
 * @returns A promise that settles once SQLite has deleted the versions.
 * @internal
 */
export function deleteColumnVersionsOfRows(
  conn: SQLiteConnection,
  versions: EarlierVersionsTable,
  rows: readonly VersionedRow[],
): Promise<void> {
  return runForEach(
    conn,
    `DELETE FROM ${versions} WHERE table_name = ? AND row_id = ?`,
    rows.map(row => [row.tableName, row.rowId]),
  )
}

/**
 * Returns the first rows that the table holds, in key order.
 *
 * @param conn - The connection to read through.
 * @param versions - The table that holds the versions.
 * @param entries - The most versions to read, of which the last row can hold more.
 * @returns The rows, or none when the table is empty.
 * @internal
 */
export async function selectFirstVersionedRows(
  conn: SQLiteConnection,
  versions: EarlierVersionsTable,
  entries: number,
): Promise<VersionedRow[]> {
  const stmt = await trustedStatement(
    conn,
    `SELECT DISTINCT tableName, rowId FROM (
       SELECT table_name AS tableName, row_id AS rowId FROM ${versions} ORDER BY table_name, row_id LIMIT ?
     )`,
  )
  return stmt.all<VersionedRow>(entries)
}
