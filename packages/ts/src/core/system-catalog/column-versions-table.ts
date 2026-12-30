import type { SQLiteConnection } from '../driver/types.js'
import { COLUMN_VERSIONS_TABLE } from '../internal-tables.js'
import { trustedStatement } from '../prepared-statements.js'

type PreparedStatement = Awaited<ReturnType<SQLiteConnection['prepare']>>

const UPSERT_COLUMN_VERSION = `INSERT INTO ${COLUMN_VERSIONS_TABLE} (table_name, row_id, column_name, hlc, node_id)
       VALUES (?, ?, ?, ?, ?)
       ON CONFLICT(table_name, row_id, column_name)
       DO UPDATE SET hlc = excluded.hlc, node_id = excluded.node_id`
const UPSERT_NEWER_COLUMN_VERSION = `${UPSERT_COLUMN_VERSION}
       WHERE excluded.hlc > ${COLUMN_VERSIONS_TABLE}.hlc`
const MAX_REPEATED_KEY_BYTES = 1024 * 1024

/**
 * Creates the table that holds, for each column of each row, the timestamp and the node of its last write, where
 * the table is missing.
 *
 * @param conn - The writer connection.
 * @returns A promise that settles once the table exists.
 * @internal
 */
export async function ensureColumnVersionsTable(conn: SQLiteConnection): Promise<void> {
  await conn.exec(`
CREATE TABLE IF NOT EXISTS "${COLUMN_VERSIONS_TABLE}" (
  table_name TEXT NOT NULL,
  row_id TEXT NOT NULL,
  column_name TEXT NOT NULL,
  hlc TEXT NOT NULL,
  node_id TEXT NOT NULL,
  PRIMARY KEY (table_name, row_id, column_name)
)`)
}

/**
 * Returns the latest timestamp that the table holds across every column.
 *
 * @param conn - The connection to read the table through.
 * @returns That timestamp, or `null` when the table holds no stamped column.
 * @internal
 */
export async function selectMaxColumnVersionHlc(conn: SQLiteConnection): Promise<string | null> {
  const stmt = await conn.prepare(`SELECT MAX(hlc) AS max_hlc FROM ${COLUMN_VERSIONS_TABLE} WHERE hlc != ''`)
  const row = (await stmt.get()) as { max_hlc?: string | null } | undefined
  return row?.max_hlc ?? null
}

/**
 * Returns the latest timestamp that the table holds across the columns of one row.
 *
 * @param conn - The connection to read the table through.
 * @param tableName - The row's table.
 * @param rowId - The row's ID, as the change log records it.
 * @returns That timestamp, or `null` when the table holds nothing for the row.
 * @internal
 */
export async function selectMaxColumnVersionHlcForRow(
  conn: SQLiteConnection,
  tableName: string,
  rowId: string,
): Promise<string | null> {
  const stmt = await conn.prepare(
    `SELECT MAX(hlc) AS max_hlc FROM ${COLUMN_VERSIONS_TABLE} WHERE table_name = ? AND row_id = ?`,
  )
  const row = (await stmt.get(tableName, rowId)) as { max_hlc?: string | null } | undefined
  return row?.max_hlc ?? null
}

/**
 * Deletes every column version stamped later than one timestamp.
 *
 * @param conn - The writer connection.
 * @param hlc - The timestamp.
 * @returns A promise that settles once SQLite has deleted the rows.
 * @internal
 */
export async function deleteColumnVersionsAfterHlc(conn: SQLiteConnection, hlc: string): Promise<void> {
  const stmt = await conn.prepare(`DELETE FROM ${COLUMN_VERSIONS_TABLE} WHERE hlc > ?`)
  await stmt.run(hlc)
}

/**
 * Deletes every column version.
 *
 * @param conn - The writer connection.
 * @returns A promise that settles once SQLite has deleted the rows.
 * @internal
 */
export async function deleteColumnVersions(conn: SQLiteConnection): Promise<void> {
  await conn.exec(`DELETE FROM ${COLUMN_VERSIONS_TABLE}`)
}

/**
 * Records the versions of the columns that changed in one row, in the caller's transaction.
 *
 * @param conn - The writer that holds the transaction.
 * @param mode - Whether to replace every version or only those with an earlier timestamp.
 * @returns A function that takes the table, row ID, columns, timestamp, and node ID.
 * @internal
 */
export function prepareUpsertColumnVersions(conn: SQLiteConnection, mode: 'replace' | 'newer') {
  const sql = mode === 'newer' ? UPSERT_NEWER_COLUMN_VERSION : UPSERT_COLUMN_VERSION
  let statement: PreparedStatement | undefined
  return async (table: string, rowId: string, columns: string[], hlc: string, node: string): Promise<void> => {
    if (!columns.length) return
    const keyBytes = 2 * (table.length + rowId.length + hlc.length + node.length)
    if (conn.runBatchSummary && columns.length > 1 && keyBytes * columns.length <= MAX_REPEATED_KEY_BYTES) {
      await conn.runBatchSummary(
        sql,
        columns.map(column => [table, rowId, column, hlc, node]),
      )
      return
    }
    statement ??= await conn.prepare(sql)
    for (const column of columns) await statement.run(table, rowId, column, hlc, node)
  }
}

/**
 * Returns a prepared statement that records a column's last write, and replaces the version already there only
 * when the new timestamp is later.
 *
 * @param conn - The writer connection.
 * @returns The statement, which binds the table name, the row ID, the column name, the timestamp, then the node ID.
 * @internal
 */
export function prepareUpsertNewerColumnVersion(conn: SQLiteConnection): Promise<PreparedStatement> {
  return conn.prepare(UPSERT_NEWER_COLUMN_VERSION)
}

/**
 * Returns a prepared statement that deletes the version of every column of one row.
 *
 * @param conn - The writer connection.
 * @returns The statement, which binds the table name, then the row ID.
 * @internal
 */
export function prepareDeleteRowColumnVersions(conn: SQLiteConnection): Promise<PreparedStatement> {
  return conn.prepare(`DELETE FROM ${COLUMN_VERSIONS_TABLE} WHERE table_name = ? AND row_id = ?`)
}

/**
 * Returns a prepared statement that deletes the versions of one row's columns stamped at or before a timestamp.
 *
 * @param conn - The writer connection.
 * @returns The statement, which binds the table name, the row ID, then the timestamp.
 * @internal
 */
export function prepareDeleteRowColumnVersionsUpToHlc(conn: SQLiteConnection): Promise<PreparedStatement> {
  return conn.prepare(`DELETE FROM ${COLUMN_VERSIONS_TABLE} WHERE table_name = ? AND row_id = ? AND hlc <= ?`)
}

/**
 * Returns whether the table holds a version for any row of one table.
 *
 * @param conn - The connection to read the table through.
 * @param table - The stored name of the table.
 * @returns `true` when the table holds such a version.
 * @internal
 */
export async function selectColumnVersionExists(conn: SQLiteConnection, table: string): Promise<boolean> {
  const stmt = await trustedStatement(
    conn,
    `SELECT 1 AS present FROM ${COLUMN_VERSIONS_TABLE} WHERE table_name = ? LIMIT 1`,
  )
  return (await stmt.get(table)) !== undefined
}

/**
 * Moves every column version of one table to the table's new name, after `ALTER TABLE ... RENAME TO`, in place of the
 * versions that a dropped table leaves under that name.
 *
 * @param conn - The writer connection, inside the transaction that renames the table.
 * @param from - The table's name before the rename.
 * @param to - The table's name after the rename.
 * @returns A promise that settles once SQLite has moved the rows.
 * @internal
 */
export async function updateColumnVersionsTableName(conn: SQLiteConnection, from: string, to: string): Promise<void> {
  if (from === to || !(await selectColumnVersionExists(conn, from))) return
  await deleteColumnVersionsOfTable(conn, to)
  const stmt = await trustedStatement(conn, `UPDATE ${COLUMN_VERSIONS_TABLE} SET table_name = ? WHERE table_name = ?`)
  await stmt.run(to, from)
}

/**
 * Moves every version of one column to the column's new name, after `ALTER TABLE ... RENAME COLUMN`.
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
  if (from.toLowerCase() !== to.toLowerCase()) await deleteColumnVersionsOfColumn(conn, table, to)
  const stmt = await trustedStatement(
    conn,
    `UPDATE ${COLUMN_VERSIONS_TABLE} SET column_name = ? WHERE table_name = ? AND column_name = ? COLLATE NOCASE`,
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
