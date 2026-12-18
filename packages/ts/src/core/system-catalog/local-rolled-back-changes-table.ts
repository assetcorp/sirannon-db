import type { SQLiteConnection } from '../driver/types.js'
import { LOCAL_ROLLED_BACK_CHANGES_TABLE } from '../internal-tables.js'
import {
  ROLLED_BACK_CHANGE_COLUMNS,
  type RolledBackChange,
  type RolledBackChangeRow,
  rolledBackChangeFromRow,
} from './rolled-back-changes-table.js'

/**
 * Returns the path of the store that keeps a node's rolled-back changes outside the replicated database from feature
 * level 6.
 *
 * @param databasePath - The path of the replicated database.
 * @returns The path of the store, next to the database.
 * @internal
 */
export function localRolledBackChangesPath(databasePath: string): string {
  return `${databasePath}.rolled-back-changes`
}

/**
 * Creates the table that keeps this node's rolled-back changes in the store outside the replicated database, where the
 * table is missing. A full copy replaces the change log that numbered each change, so a change keeps one row for each
 * pair of sequence and transaction ID, and changes from two replaced files that reuse one sequence keep a row each.
 *
 * @param conn - The connection to the store.
 * @returns A promise that settles once the table exists.
 * @internal
 */
export async function ensureLocalRolledBackChangesTable(conn: SQLiteConnection): Promise<void> {
  await conn.exec(
    `CREATE TABLE IF NOT EXISTS "${LOCAL_ROLLED_BACK_CHANGES_TABLE}" (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      seq INTEGER NOT NULL,
      rolled_back_at REAL NOT NULL,
      rolled_back_in_term TEXT NOT NULL,
      table_name TEXT NOT NULL,
      operation TEXT NOT NULL,
      row_id TEXT NOT NULL,
      old_data TEXT,
      new_data TEXT,
      node_id TEXT NOT NULL,
      tx_id TEXT NOT NULL,
      hlc TEXT NOT NULL,
      compared_with_primary INTEGER NOT NULL,
      UNIQUE (seq, tx_id)
    )`,
  )
}

/**
 * Prepares the statement that keeps one rolled-back change in the store. A change that the store already keeps stays,
 * and takes the compared mark when the new copy carries it.
 *
 * @param conn - The connection to the store, inside the transaction that keeps the changes.
 * @returns A function that keeps one change.
 * @internal
 */
export async function prepareUpsertLocalRolledBackChange(
  conn: SQLiteConnection,
): Promise<(row: RolledBackChangeRow) => Promise<void>> {
  const stmt = await conn.prepare(
    `INSERT INTO "${LOCAL_ROLLED_BACK_CHANGES_TABLE}" (${ROLLED_BACK_CHANGE_COLUMNS})
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
     ON CONFLICT(seq, tx_id) DO UPDATE SET
       compared_with_primary = MAX(compared_with_primary, excluded.compared_with_primary)`,
  )
  return async row => {
    await stmt.run(
      row.seq,
      row.rolled_back_at,
      row.rolled_back_in_term,
      row.table_name,
      row.operation,
      row.row_id,
      row.old_data,
      row.new_data,
      row.node_id,
      row.tx_id,
      row.hlc,
      Number(row.compared_with_primary) === 1 ? 1 : 0,
    )
  }
}

/**
 * Returns every rolled-back change that the store keeps, oldest first.
 *
 * @param conn - The connection to the store.
 * @returns The rolled-back changes.
 * @internal
 */
export async function selectLocalRolledBackChanges(conn: SQLiteConnection): Promise<RolledBackChange[]> {
  const stmt = await conn.prepare(
    `SELECT ${ROLLED_BACK_CHANGE_COLUMNS} FROM "${LOCAL_ROLLED_BACK_CHANGES_TABLE}" ORDER BY id`,
  )
  const rows = await stmt.all<RolledBackChangeRow>()
  return rows.map(rolledBackChangeFromRow)
}

/**
 * Returns one page of the rolled-back changes that the store keeps, as SQLite stores them, with the ID that orders them.
 *
 * @param conn - The connection to the store.
 * @param afterId - The ID after which the page starts.
 * @param limit - The most changes to return.
 * @returns The changes, oldest first.
 * @internal
 */
export async function selectLocalRolledBackChangeRows(
  conn: SQLiteConnection,
  afterId: bigint,
  limit: number,
): Promise<(RolledBackChangeRow & { id: number | bigint })[]> {
  const stmt = await conn.prepare(
    `SELECT id, ${ROLLED_BACK_CHANGE_COLUMNS} FROM "${LOCAL_ROLLED_BACK_CHANGES_TABLE}" WHERE id > ? ORDER BY id LIMIT ?`,
  )
  return stmt.all<RolledBackChangeRow & { id: number | bigint }>(afterId.toString(), limit)
}

/**
 * Deletes every rolled-back change that the store keeps.
 *
 * @param conn - The connection to the store.
 * @returns A promise that settles once SQLite has deleted the rows.
 * @internal
 */
export async function deleteLocalRolledBackChanges(conn: SQLiteConnection): Promise<void> {
  await conn.exec(`DELETE FROM "${LOCAL_ROLLED_BACK_CHANGES_TABLE}"`)
}
