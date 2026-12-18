import type { SQLiteConnection } from '../driver/types.js'
import { ROLLED_BACK_CHANGES_TABLE } from '../internal-tables.js'

/**
 * Describes one change that this node undid or replaced when it reconciled its history with a new primary's, which
 * the node keeps so that an operator can review a write that the group never held on a majority of its voters.
 *
 * @public
 */
export interface RolledBackChange {
  /** Holds the change's position in this node's change log before the node undid it. */
  seq: bigint
  /** Holds the time, in seconds since the Unix epoch, at which the node undid the change. */
  rolledBackAt: number
  /** Holds the primary term with whose history the node reconciled when it undid the change. */
  rolledBackInTerm: bigint
  /** Holds the name of the table that the change wrote. */
  tableName: string
  /** Holds the change's operation: `INSERT`, `UPDATE`, or `DELETE`. */
  operation: string
  /** Holds the SQLite row ID of the row that the change wrote. */
  rowId: string
  /** Holds the row as it stood before the change, encoded as the change log encodes it, or null for an insert. */
  oldData: string | null
  /** Holds the row as the change left it, encoded as the change log encodes it, or null for a delete. */
  newData: string | null
  /** Holds the ID of the node that wrote the change. */
  nodeId: string
  /** Holds the ID of the transaction that wrote the change. */
  txId: string
  /** Holds the hybrid logical clock timestamp of the change. */
  hlc: string
  /**
   * Is true when the node compared its history with the primary's and found that the primary lacked the change. Is
   * false when the primary no longer kept the history to compare against, so that the primary can also hold the change.
   */
  comparedWithPrimary: boolean
}

/**
 * Holds one rolled-back change as SQLite stores it.
 *
 * @internal
 */
export interface RolledBackChangeRow {
  seq: number | bigint
  rolled_back_at: number
  rolled_back_in_term: string
  table_name: string
  operation: string
  row_id: string
  old_data: string | null
  new_data: string | null
  node_id: string
  tx_id: string
  hlc: string
  compared_with_primary: number | bigint
}

/**
 * Names the history changes that the current primary can lack: those stamped later than the last transaction that the
 * node shares with the primary, or, when the node finds no such transaction, every one that the primary did not write.
 *
 * @internal
 */
export type UnsharedChanges = { afterHlc: string | null } | { notFromPrimary: string }

/**
 * Holds the columns of a rolled-back change in the order that SQLite stores them.
 *
 * @internal
 */
export const ROLLED_BACK_CHANGE_COLUMNS =
  'seq, rolled_back_at, rolled_back_in_term, table_name, operation, row_id, old_data, new_data, node_id, tx_id, hlc, compared_with_primary'

const COPIED_CHANGE_COLUMNS =
  'seq, ? AS rolled_back_at, ? AS rolled_back_in_term, table_name, operation, row_id, old_data, new_data, node_id, tx_id, hlc'

const KEEP_STRONGER_COMPARISON =
  'ON CONFLICT(seq) DO UPDATE SET compared_with_primary = MAX(compared_with_primary, excluded.compared_with_primary)'

function originPlaceholders(originCount: number): string {
  return Array.from({ length: originCount }, () => '?').join(', ')
}

function unsharedFilter(unshared: UnsharedChanges, origins: readonly string[]) {
  const members = `node_id IN (${originPlaceholders(origins.length)})`
  if ('notFromPrimary' in unshared)
    return {
      where: `hlc != '' AND ${members} AND node_id != ?`,
      params: [...origins, unshared.notFromPrimary],
      compared: 0,
    }
  return { where: `hlc != '' AND hlc > ? AND ${members}`, params: [unshared.afterHlc ?? '', ...origins], compared: 1 }
}

/**
 * Converts a stored rolled-back change into the shape that the public API returns.
 *
 * @param row - The change as SQLite stores it.
 * @returns The change with its sequence and term as `bigint` values.
 * @internal
 */
export function rolledBackChangeFromRow(row: RolledBackChangeRow): RolledBackChange {
  return {
    seq: BigInt(row.seq),
    rolledBackAt: Number(row.rolled_back_at),
    rolledBackInTerm: BigInt(row.rolled_back_in_term),
    tableName: row.table_name,
    operation: row.operation,
    rowId: row.row_id,
    oldData: row.old_data,
    newData: row.new_data,
    nodeId: row.node_id,
    txId: row.tx_id,
    hlc: row.hlc,
    comparedWithPrimary: Number(row.compared_with_primary) === 1,
  }
}

/**
 * Creates the table that keeps the changes that this node undid when it reconciled its history, where the table is
 * missing.
 *
 * @param conn - The writer connection.
 * @returns A promise that settles once the table exists.
 * @internal
 */
export async function ensureRolledBackChangesTable(conn: SQLiteConnection): Promise<void> {
  await conn.exec(
    `CREATE TABLE IF NOT EXISTS "${ROLLED_BACK_CHANGES_TABLE}" (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      seq INTEGER NOT NULL UNIQUE,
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
      compared_with_primary INTEGER NOT NULL
    )`,
  )
}

async function insertUnsharedChanges(
  conn: SQLiteConnection,
  changesTable: string,
  origins: readonly string[],
  unshared: UnsharedChanges,
  term: bigint,
  nowSeconds: number,
): Promise<void> {
  if (origins.length === 0) return
  const { where, params, compared } = unsharedFilter(unshared, origins)
  const stmt = await conn.prepare(
    `INSERT INTO "${ROLLED_BACK_CHANGES_TABLE}" (${ROLLED_BACK_CHANGE_COLUMNS})
     SELECT ${COPIED_CHANGE_COLUMNS}, ${compared} AS compared_with_primary FROM "${changesTable}"
     WHERE ${where}
     ORDER BY seq
     ${KEEP_STRONGER_COMPARISON}`,
  )
  await stmt.run(nowSeconds, term.toString(), ...params)
}

/**
 * Copies every history change stamped later than one timestamp from the change log into the table of rolled-back
 * changes, marked as compared with the primary, so that the copies outlast the undo or full copy that follows. A change
 * that the table already keeps stays, and takes the compared mark.
 *
 * @param conn - The connection that runs the undo's transaction.
 * @param changesTable - The change log table.
 * @param origins - The IDs of the group members whose changes form the history.
 * @param hlc - The timestamp after which to copy, or null to copy every history change.
 * @param term - The primary term with whose history the node reconciles.
 * @param nowSeconds - The time to record for the undo, in seconds since the Unix epoch.
 * @returns A promise that settles once SQLite has copied the changes, at once when `origins` is empty.
 * @internal
 */
export function insertRolledBackChangesAfterHlc(
  conn: SQLiteConnection,
  changesTable: string,
  origins: readonly string[],
  hlc: string | null,
  term: bigint,
  nowSeconds: number,
): Promise<void> {
  return insertUnsharedChanges(conn, changesTable, origins, { afterHlc: hlc }, term, nowSeconds)
}

/**
 * Copies every history change that the primary did not write from the change log into the table of rolled-back
 * changes, marked as not compared with the primary, for a full copy that follows when the primary no longer keeps the
 * history that the node would compare against. A change that the table already keeps stays as it is.
 *
 * @param conn - The writer connection.
 * @param changesTable - The change log table.
 * @param origins - The IDs of the group members whose changes form the history.
 * @param primaryNodeId - The current primary's node ID, whose changes this function leaves out because the primary holds them.
 * @param term - The primary term of the full copy that follows.
 * @param nowSeconds - The time to record, in seconds since the Unix epoch.
 * @returns A promise that settles once SQLite has copied the changes, at once when `origins` is empty.
 * @internal
 */
export function insertRolledBackChangesNotFromPrimary(
  conn: SQLiteConnection,
  changesTable: string,
  origins: readonly string[],
  primaryNodeId: string,
  term: bigint,
  nowSeconds: number,
): Promise<void> {
  return insertUnsharedChanges(conn, changesTable, origins, { notFromPrimary: primaryNodeId }, term, nowSeconds)
}

/**
 * Returns one page of the history changes that the current primary can lack, in the shape of rolled-back changes, by
 * the same rules as {@link insertRolledBackChangesAfterHlc} and {@link insertRolledBackChangesNotFromPrimary}, so that
 * a node can keep them outside the database that a full copy replaces.
 *
 * @param conn - The connection to read the change log through.
 * @param changesTable - The change log table.
 * @param origins - The IDs of the group members whose changes form the history.
 * @param unshared - Which changes the primary can lack.
 * @param stamp - The primary term of the full copy that follows, and the time to record, in seconds since the Unix epoch.
 * @param afterSeq - The sequence after which the page starts.
 * @param limit - The most changes to return.
 * @returns The changes, oldest first, or none when `origins` is empty.
 * @internal
 */
export async function selectUnsharedChanges(
  conn: SQLiteConnection,
  changesTable: string,
  origins: readonly string[],
  unshared: UnsharedChanges,
  stamp: { term: bigint; nowSeconds: number },
  afterSeq: bigint,
  limit: number,
): Promise<RolledBackChangeRow[]> {
  if (origins.length === 0) return []
  const { where, params, compared } = unsharedFilter(unshared, origins)
  const stmt = await conn.prepare(
    `SELECT ${COPIED_CHANGE_COLUMNS}, ${compared} AS compared_with_primary FROM "${changesTable}"
     WHERE ${where} AND seq > ?
     ORDER BY seq LIMIT ?`,
  )
  return stmt.all<RolledBackChangeRow>(stamp.nowSeconds, stamp.term.toString(), ...params, afterSeq.toString(), limit)
}

/**
 * Returns one page of the changes that this node keeps from its rollbacks in the database, with the ID that orders
 * them, so that a node can move them out of a database that a full copy replaces.
 *
 * @param conn - The connection to read the table through.
 * @param afterId - The ID after which the page starts.
 * @param limit - The most changes to return.
 * @returns The changes, oldest first.
 * @internal
 */
export async function selectRolledBackChangeRows(
  conn: SQLiteConnection,
  afterId: bigint,
  limit: number,
): Promise<(RolledBackChangeRow & { id: number | bigint })[]> {
  const stmt = await conn.prepare(
    `SELECT id, ${ROLLED_BACK_CHANGE_COLUMNS} FROM "${ROLLED_BACK_CHANGES_TABLE}" WHERE id > ? ORDER BY id LIMIT ?`,
  )
  return stmt.all<RolledBackChangeRow & { id: number | bigint }>(afterId.toString(), limit)
}

/**
 * Returns every change that this node has rolled back and still keeps, oldest first.
 *
 * @param conn - The connection to read the table through.
 * @returns The rolled-back changes.
 * @internal
 */
export async function selectRolledBackChanges(conn: SQLiteConnection): Promise<RolledBackChange[]> {
  const stmt = await conn.prepare(
    `SELECT ${ROLLED_BACK_CHANGE_COLUMNS} FROM "${ROLLED_BACK_CHANGES_TABLE}" ORDER BY id`,
  )
  const rows = await stmt.all<RolledBackChangeRow>()
  return rows.map(rolledBackChangeFromRow)
}

/**
 * Deletes every change that this node keeps from its rollbacks.
 *
 * @param conn - The writer connection.
 * @returns A promise that settles once SQLite has deleted the rows.
 * @internal
 */
export async function deleteRolledBackChanges(conn: SQLiteConnection): Promise<void> {
  await conn.exec(`DELETE FROM "${ROLLED_BACK_CHANGES_TABLE}"`)
}
