import type { SQLiteConnection } from '../driver/types.js'
import { trustedStatement } from '../prepared-statements.js'
import { type EarlierVersionsTable, ROW_TOMBSTONE_COLUMN } from './column-versions-table.js'

/**
 * Returns the latest timestamp that the table holds across every column.
 *
 * @param conn - The connection to read the table through.
 * @param versions - The table that holds the versions.
 * @returns That timestamp, or `null` when the table holds no stamped column.
 * @internal
 */
export async function selectMaxColumnVersionHlc(
  conn: SQLiteConnection,
  versions: EarlierVersionsTable,
): Promise<string | null> {
  const stmt = await conn.prepare(`SELECT MAX(hlc) AS max_hlc FROM ${versions} WHERE hlc != ''`)
  const row = (await stmt.get()) as { max_hlc?: string | null } | undefined
  return row?.max_hlc ?? null
}

/**
 * Returns whether any row of one table has a column version.
 *
 * @param conn - The connection to read the table through.
 * @param versions - The table that holds the versions.
 * @param table - The stored name of the table to look for.
 * @returns `true` when a row of that table has a version.
 * @internal
 */
export async function selectColumnVersionExists(
  conn: SQLiteConnection,
  versions: EarlierVersionsTable,
  table: string,
): Promise<boolean> {
  const stmt = await trustedStatement(conn, `SELECT 1 AS present FROM ${versions} WHERE table_name = ? LIMIT 1`)
  return (await stmt.get(table)) !== undefined
}

/**
 * Deletes every column version stamped later than one timestamp.
 *
 * @param conn - The writer connection.
 * @param versions - The table that holds the versions.
 * @param hlc - The timestamp.
 * @returns A promise that settles once SQLite has deleted the rows.
 * @internal
 */
export async function deleteColumnVersionsAfterHlc(
  conn: SQLiteConnection,
  versions: EarlierVersionsTable,
  hlc: string,
): Promise<void> {
  const stmt = await conn.prepare(`DELETE FROM ${versions} WHERE hlc > ?`)
  await stmt.run(hlc)
}

/**
 * Deletes every column version.
 *
 * @param conn - The writer connection.
 * @param versions - The table that holds the versions.
 * @returns A promise that settles once SQLite has deleted the rows.
 * @internal
 */
export async function deleteColumnVersions(conn: SQLiteConnection, versions: EarlierVersionsTable): Promise<void> {
  await conn.exec(`DELETE FROM ${versions}`)
}

/**
 * Moves the column versions of one table to the table's new name, after `ALTER TABLE ... RENAME TO`. It first deletes
 * the versions that an earlier table left under the new name.
 *
 * The change log keeps the deletes of the table under its earlier name, so the function also deletes the versions from
 * before each delete. A node that returns to its replication group undoes no change from before a schema change, so
 * nothing needs those versions again.
 *
 * @param conn - The writer connection, inside the transaction that renames the table.
 * @param versions - The table that holds the versions.
 * @param from - The table's name before the rename.
 * @param to - The table's name after the rename.
 * @returns A promise that settles once SQLite has moved the versions.
 * @internal
 */
export async function updateColumnVersionsTableName(
  conn: SQLiteConnection,
  versions: EarlierVersionsTable,
  from: string,
  to: string,
): Promise<void> {
  if (from === to) return
  await deleteColumnVersionsOfTable(conn, versions, to)
  const beforeDeletes = await trustedStatement(
    conn,
    `DELETE FROM ${versions} WHERE rowid IN (
       SELECT version.rowid FROM ${versions} AS deleted CROSS JOIN ${versions} AS version
       WHERE deleted.table_name = ? AND deleted.column_name = '${ROW_TOMBSTONE_COLUMN}'
         AND version.table_name = deleted.table_name AND version.row_id = deleted.row_id
         AND version.column_name > '${ROW_TOMBSTONE_COLUMN}' AND version.hlc < deleted.hlc
     )`,
  )
  await beforeDeletes.run(from)
  const stmt = await trustedStatement(conn, `UPDATE ${versions} SET table_name = ? WHERE table_name = ?`)
  await stmt.run(to, from)
}

/**
 * Moves every version of one column to the column's new name, after `ALTER TABLE ... RENAME COLUMN`, in place of the
 * versions of an earlier column with that name.
 *
 * @param conn - The writer connection, inside the transaction that renames the column.
 * @param versions - The table that holds the versions.
 * @param table - The column's table.
 * @param from - The column's name before the rename.
 * @param to - The column's name after the rename.
 * @returns A promise that settles once SQLite has moved the rows.
 * @internal
 */
export async function updateColumnVersionsColumnName(
  conn: SQLiteConnection,
  versions: EarlierVersionsTable,
  table: string,
  from: string,
  to: string,
): Promise<void> {
  if (from.toLowerCase() !== to.toLowerCase()) await deleteColumnVersionsOfColumn(conn, versions, table, to)
  const stmt = await trustedStatement(
    conn,
    `UPDATE OR REPLACE ${versions} SET column_name = ? WHERE table_name = ? AND column_name = ? COLLATE NOCASE`,
  )
  await stmt.run(to, table, from)
}

/**
 * Deletes every version of one column, after `ALTER TABLE ... DROP COLUMN`, so that a later column of the same name
 * starts without versions.
 *
 * @param conn - The writer connection, inside the transaction that drops the column.
 * @param versions - The table that holds the versions.
 * @param table - The column's table.
 * @param column - The dropped column.
 * @returns A promise that settles once SQLite has deleted the rows.
 * @internal
 */
export async function deleteColumnVersionsOfColumn(
  conn: SQLiteConnection,
  versions: EarlierVersionsTable,
  table: string,
  column: string,
): Promise<void> {
  const stmt = await trustedStatement(
    conn,
    `DELETE FROM ${versions} WHERE table_name = ? AND column_name = ? COLLATE NOCASE`,
  )
  await stmt.run(table, column)
}

/**
 * Deletes every column version of one table, after `DROP TABLE`, so that a later table of the same name, whether
 * created or renamed into place, starts without versions.
 *
 * @param conn - The writer connection, inside the transaction that drops the table.
 * @param versions - The table that holds the versions.
 * @param table - The stored name of the dropped table.
 * @returns A promise that settles once SQLite has deleted the rows.
 * @internal
 */
export async function deleteColumnVersionsOfTable(
  conn: SQLiteConnection,
  versions: EarlierVersionsTable,
  table: string,
): Promise<void> {
  const stmt = await trustedStatement(conn, `DELETE FROM ${versions} WHERE table_name = ?`)
  await stmt.run(table)
}
