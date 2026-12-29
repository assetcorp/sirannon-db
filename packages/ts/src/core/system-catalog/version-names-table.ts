import type { SQLiteConnection } from '../driver/types.js'
import { VERSION_NAMES_TABLE, VERSIONS_TABLE } from '../internal-tables.js'
import { trustedStatement } from '../prepared-statements.js'
import { runForEach } from './batched-statement.js'

/**
 * Identifies one table or one column by its name and by the ID that the row versions refer to.
 *
 * @internal
 */
export interface VersionName {
  id: number
  name: string
}

const INSERT_NAME = `INSERT INTO ${VERSION_NAMES_TABLE} (kind, table_id, name) VALUES (?, ?, ?)`

/**
 * Creates the table that holds the name of each table, column, and node to which the row versions refer, where the
 * table is missing.
 *
 * @param conn - The writer connection.
 * @returns A promise that settles once the table exists.
 * @internal
 */
export async function ensureVersionNamesTable(conn: SQLiteConnection): Promise<void> {
  await conn.exec(`
CREATE TABLE IF NOT EXISTS "${VERSION_NAMES_TABLE}" (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  kind TEXT NOT NULL CHECK (kind IN ('table', 'column', 'node')),
  table_id INTEGER NOT NULL DEFAULT 0,
  name TEXT NOT NULL,
  UNIQUE (kind, table_id, name)
)`)
}

/**
 * Returns the ID of a table whose rows have versions.
 *
 * @param conn - The connection to read through.
 * @param table - The stored name of the table.
 * @returns The ID, or `null` when no version refers to the table.
 * @internal
 */
export function selectVersionedTableId(conn: SQLiteConnection, table: string): Promise<number | null> {
  return selectNameId(conn, 'table', 0, table)
}

/**
 * Returns the ID of a column of a table whose rows have versions.
 *
 * @param conn - The connection to read through.
 * @param tableId - The table's ID.
 * @param column - The stored name of the column.
 * @returns The ID, or `null` when no version can refer to the column.
 * @internal
 */
export function selectVersionedColumnId(
  conn: SQLiteConnection,
  tableId: number,
  column: string,
): Promise<number | null> {
  return selectNameId(conn, 'column', tableId, column)
}

/**
 * Returns the ID of a node that stamped a version.
 *
 * @param conn - The connection to read through.
 * @param nodeId - The node's ID in the replication group or on the device.
 * @returns The ID that the versions use, or `null` when no version refers to the node.
 * @internal
 */
export function selectVersionNodeId(conn: SQLiteConnection, nodeId: string): Promise<number | null> {
  return selectNameId(conn, 'node', 0, nodeId)
}

async function selectNameId(
  conn: SQLiteConnection,
  kind: 'table' | 'column' | 'node',
  tableId: number,
  name: string,
): Promise<number | null> {
  const stmt = await trustedStatement(
    conn,
    `SELECT id AS id FROM ${VERSION_NAMES_TABLE} WHERE kind = ? AND table_id = ? AND name = ?`,
  )
  const row = await stmt.get<{ id: number | bigint }>(kind, tableId, name)
  return row === undefined ? null : Number(row.id)
}

/**
 * Returns the node ID behind the ID that the versions use for it.
 *
 * @param conn - The connection to read through.
 * @param id - The ID that the versions use.
 * @returns The node's ID in the replication group or on the device, or an empty text when no node has that ID.
 * @internal
 */
export async function selectVersionNodeName(conn: SQLiteConnection, id: number): Promise<string> {
  const stmt = await trustedStatement(conn, `SELECT name AS name FROM ${VERSION_NAMES_TABLE} WHERE id = ?`)
  return (await stmt.get<{ name: string }>(id))?.name ?? ''
}

/**
 * Returns the columns to which the versions of a table can refer.
 *
 * @param conn - The connection to read through.
 * @param tableId - The table's ID.
 * @returns The columns, in the order in which Sirannon records them.
 * @internal
 */
export async function selectVersionedColumns(conn: SQLiteConnection, tableId: number): Promise<VersionName[]> {
  const stmt = await trustedStatement(
    conn,
    `SELECT id AS id, name AS name FROM ${VERSION_NAMES_TABLE} WHERE kind = 'column' AND table_id = ? ORDER BY id`,
  )
  const columns = await stmt.all<{ id: number | bigint; name: string }>(tableId)
  return columns.map(({ id, name }) => ({ id: Number(id), name }))
}

/**
 * Records a table whose rows are about to get versions.
 *
 * @param conn - The writer connection.
 * @param table - The stored name of the table.
 * @returns The table's ID.
 * @internal
 */
export async function insertVersionedTable(conn: SQLiteConnection, table: string): Promise<number> {
  const stmt = await trustedStatement(conn, INSERT_NAME)
  return Number((await stmt.run('table', 0, table)).lastInsertRowId)
}

/**
 * Records a column of a table whose rows have versions.
 *
 * @param conn - The writer connection.
 * @param tableId - The table's ID.
 * @param column - The stored name of the column.
 * @returns The column's ID.
 * @internal
 */
export async function insertVersionedColumn(conn: SQLiteConnection, tableId: number, column: string): Promise<number> {
  const stmt = await trustedStatement(conn, INSERT_NAME)
  return Number((await stmt.run('column', tableId, column)).lastInsertRowId)
}

/**
 * Records a node that stamped a version.
 *
 * @param conn - The writer connection.
 * @param nodeId - The node's ID in the replication group or on the device.
 * @returns The ID that the versions use.
 * @internal
 */
export async function insertVersionNode(conn: SQLiteConnection, nodeId: string): Promise<number> {
  const stmt = await trustedStatement(conn, INSERT_NAME)
  return Number((await stmt.run('node', 0, nodeId)).lastInsertRowId)
}

/**
 * Gives the versions of a table or a column its new name.
 *
 * @param conn - The writer connection, inside the transaction that renames the table or the column.
 * @param id - The ID of the table or the column.
 * @param to - The stored name after the rename.
 * @returns A promise that settles once SQLite has changed the name.
 * @internal
 */
export async function updateVersionName(conn: SQLiteConnection, id: number, to: string): Promise<void> {
  const stmt = await trustedStatement(conn, `UPDATE ${VERSION_NAMES_TABLE} SET name = ? WHERE id = ?`)
  await stmt.run(to, id)
}

/**
 * Deletes the record of a column whose versions the caller has deleted.
 *
 * @param conn - The writer connection.
 * @param columnId - The column's ID.
 * @returns A promise that settles once SQLite has deleted the record.
 * @internal
 */
export async function deleteVersionedColumn(conn: SQLiteConnection, columnId: number): Promise<void> {
  const stmt = await trustedStatement(conn, `DELETE FROM ${VERSION_NAMES_TABLE} WHERE id = ?`)
  await stmt.run(columnId)
}

/**
 * Deletes the record of a table and of each of its columns, once the caller has deleted the table's versions.
 *
 * @param conn - The writer connection.
 * @param tableId - The table's ID.
 * @returns A promise that settles once SQLite has deleted the records.
 * @internal
 */
export async function deleteVersionedTable(conn: SQLiteConnection, tableId: number): Promise<void> {
  const stmt = await trustedStatement(
    conn,
    `DELETE FROM ${VERSION_NAMES_TABLE} WHERE id = ? OR (kind = 'column' AND table_id = ?)`,
  )
  await stmt.run(tableId, tableId)
}

/**
 * Deletes the record of every table, column, and node, once the caller has deleted every version.
 *
 * @param conn - The writer connection.
 * @returns A promise that settles once SQLite has deleted the records.
 * @internal
 */
export async function deleteVersionNames(conn: SQLiteConnection): Promise<void> {
  await conn.exec(`DELETE FROM ${VERSION_NAMES_TABLE}`)
}

/**
 * Deletes the record of each table that the database does not hold and to which no version refers, together with the
 * records of its columns.
 *
 * @param conn - The writer connection.
 * @returns A promise that settles once SQLite has deleted the records.
 * @internal
 */
export async function deleteNamesOfMissingTables(conn: SQLiteConnection): Promise<void> {
  await conn.exec(
    `DELETE FROM ${VERSION_NAMES_TABLE} WHERE kind IN ('table', 'column') AND CASE kind WHEN 'table' THEN id ELSE table_id END IN (
       SELECT versioned.id FROM ${VERSION_NAMES_TABLE} AS versioned
       WHERE versioned.kind = 'table'
         AND versioned.name COLLATE NOCASE NOT IN (SELECT name FROM main.sqlite_schema WHERE type = 'table')
         AND NOT EXISTS (SELECT 1 FROM ${VERSIONS_TABLE} AS version WHERE version.table_id = versioned.id)
     )`,
  )
}

/**
 * Returns every node that a version can refer to.
 *
 * @param conn - The connection to read through.
 * @returns The IDs that the versions use.
 * @internal
 */
export async function selectVersionNodes(conn: SQLiteConnection): Promise<number[]> {
  const stmt = await conn.prepare(`SELECT id AS id FROM ${VERSION_NAMES_TABLE} WHERE kind = 'node'`)
  return (await stmt.all<{ id: number | bigint }>()).map(({ id }) => Number(id))
}

/**
 * Retires the records of some nodes, so that every later write by such a node refers to a new record. The caller can
 * then delete a retired record as soon as it finds no version that refers to it.
 *
 * @param conn - The writer connection.
 * @param ids - The IDs that the versions use.
 * @returns A promise that settles after the write.
 * @internal
 */
export function updateRetiredVersionNodes(conn: SQLiteConnection, ids: readonly number[]): Promise<void> {
  return runForEach(
    conn,
    `UPDATE ${VERSION_NAMES_TABLE} SET table_id = id WHERE id = ? AND kind = 'node'`,
    ids.map(id => [id]),
  )
}

/**
 * Deletes the retired records of some nodes to which no version refers.
 *
 * @param conn - The writer connection.
 * @param ids - The IDs that the versions use.
 * @returns A promise that settles after the write.
 * @internal
 */
export function deleteRetiredVersionNodes(conn: SQLiteConnection, ids: readonly number[]): Promise<void> {
  return runForEach(
    conn,
    `DELETE FROM ${VERSION_NAMES_TABLE} WHERE id = ? AND kind = 'node' AND table_id = id`,
    ids.map(id => [id]),
  )
}
