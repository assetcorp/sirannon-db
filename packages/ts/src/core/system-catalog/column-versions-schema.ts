import type { SQLiteConnection } from '../driver/types.js'
import { COLUMN_VERSIONS_TABLE } from '../internal-tables.js'
import { trustedStatement } from '../prepared-statements.js'
import { ROW_TOMBSTONE_COLUMN } from './column-versions-table.js'

/**
 * Moves the column versions of one table to the table's new name, after `ALTER TABLE ... RENAME TO`. It first deletes
 * the versions that an earlier table left under the new name.
 *
 * The change log keeps the deletes of the table under its earlier name, so the function also deletes the versions from
 * before each delete. A node that returns to its replication group undoes no change from before a schema change, so
 * nothing needs those versions again.
 *
 * @param conn - The writer connection, inside the transaction that renames the table.
 * @param from - The table's name before the rename.
 * @param to - The table's name after the rename.
 * @returns A promise that settles once SQLite has moved the versions.
 * @internal
 */
export async function updateColumnVersionsTableName(conn: SQLiteConnection, from: string, to: string): Promise<void> {
  if (from === to) return
  await deleteColumnVersionsOfTable(conn, to)
  const beforeDeletes = await trustedStatement(
    conn,
    `DELETE FROM ${COLUMN_VERSIONS_TABLE} WHERE rowid IN (
       SELECT version.rowid FROM ${COLUMN_VERSIONS_TABLE} AS deleted CROSS JOIN ${COLUMN_VERSIONS_TABLE} AS version
       WHERE deleted.table_name = ? AND deleted.column_name = '${ROW_TOMBSTONE_COLUMN}'
         AND version.table_name = deleted.table_name AND version.row_id = deleted.row_id
         AND version.column_name > '${ROW_TOMBSTONE_COLUMN}' AND version.hlc < deleted.hlc
     )`,
  )
  await beforeDeletes.run(from)
  const stmt = await trustedStatement(conn, `UPDATE ${COLUMN_VERSIONS_TABLE} SET table_name = ? WHERE table_name = ?`)
  await stmt.run(to, from)
}

/**
 * Moves every version of one column to the column's new name, after `ALTER TABLE ... RENAME COLUMN`, and replaces a
 * version that an earlier column left under that name.
 *
 * @param conn - The writer connection, inside the transaction that renames the column.
 * @param table - The column's table.
 * @param from - The column's name before the rename.
 * @param to - The column's name after the rename.
 * @returns A promise that settles once SQLite has moved the rows.
 * @internal
 */
export async function updateColumnVersionsColumnName(
  conn: SQLiteConnection,
  table: string,
  from: string,
  to: string,
): Promise<void> {
  const stmt = await trustedStatement(
    conn,
    `UPDATE OR REPLACE ${COLUMN_VERSIONS_TABLE} SET column_name = ?
     WHERE table_name = ? AND column_name = ? COLLATE NOCASE`,
  )
  await stmt.run(to, table, from)
}

/**
 * Deletes every version of one column, after `ALTER TABLE ... DROP COLUMN`, so that a later column of the same name
 * starts without versions.
 *
 * @param conn - The writer connection, inside the transaction that drops the column.
 * @param table - The column's table.
 * @param column - The dropped column.
 * @returns A promise that settles once SQLite has deleted the rows.
 * @internal
 */
export async function deleteColumnVersionsOfColumn(
  conn: SQLiteConnection,
  table: string,
  column: string,
): Promise<void> {
  const stmt = await trustedStatement(
    conn,
    `DELETE FROM ${COLUMN_VERSIONS_TABLE} WHERE table_name = ? AND column_name = ? COLLATE NOCASE`,
  )
  await stmt.run(table, column)
}

/**
 * Deletes every column version of one table, after `DROP TABLE`, so that a later table of the same name, whether
 * created or renamed into place, starts without versions.
 *
 * @param conn - The writer connection, inside the transaction that drops the table.
 * @param table - The stored name of the dropped table.
 * @returns A promise that settles once SQLite has deleted the rows.
 * @internal
 */
export async function deleteColumnVersionsOfTable(conn: SQLiteConnection, table: string): Promise<void> {
  const stmt = await trustedStatement(conn, `DELETE FROM ${COLUMN_VERSIONS_TABLE} WHERE table_name = ?`)
  await stmt.run(table)
}
