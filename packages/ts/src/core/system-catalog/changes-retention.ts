import type { SQLiteConnection } from '../driver/types.js'
import { selectMaxAssignedChangeSeq, selectMinChangeSeqSql, seqFromColumn } from './changes-table.js'
import { assertSafeIdentifier } from './columns.js'

/**
 * Locates one change in the change log by its sequence and the time at which SQLite recorded it.
 *
 * @internal
 */
export interface RecordedChange {
  seq: bigint
  /** The time in seconds since the Unix epoch. */
  changedAt: number
}

/**
 * Returns the newest change that the log recorded before a time, which marks how far a retention window has passed.
 *
 * @param conn - The connection to read the change log through.
 * @param tableName - The change log table, which has to be a safe identifier.
 * @param cutoff - The time in seconds since the Unix epoch.
 * @returns That change, or `null` when the log holds no change from before the time.
 * @internal
 */
export async function selectNewestChangeBefore(
  conn: SQLiteConnection,
  tableName: string,
  cutoff: number,
): Promise<RecordedChange | null> {
  assertSafeIdentifier(tableName)
  const stmt = await conn.prepare(
    `SELECT seq, changed_at FROM "${tableName}" WHERE changed_at < ? ORDER BY changed_at DESC, seq DESC LIMIT 1`,
  )
  const row = (await stmt.get(cutoff)) as { seq?: unknown; changed_at?: unknown } | undefined
  return row === undefined ? null : { seq: seqFromColumn(row.seq), changedAt: Number(row.changed_at) }
}

/**
 * Returns the last sequence of the oldest changes in the log, up to a limit, so that a caller can delete a large range
 * in transactions of a bounded size.
 *
 * @param conn - The connection to read the change log through.
 * @param tableName - The change log table, which has to be a safe identifier.
 * @param throughSeq - The highest sequence to consider.
 * @param limit - The most changes to include.
 * @returns The sequence of the last change included, or `null` when the log holds no change at or below `throughSeq`.
 * @internal
 */
export async function selectOldestChangesEnd(
  conn: SQLiteConnection,
  tableName: string,
  throughSeq: bigint,
  limit: number,
): Promise<bigint | null> {
  assertSafeIdentifier(tableName)
  const stmt = await conn.prepare(
    `SELECT MAX(seq) AS seq FROM (SELECT seq FROM "${tableName}" WHERE seq <= ? ORDER BY seq LIMIT ?)`,
  )
  const row = (await stmt.get(throughSeq.toString(), limit)) as { seq?: unknown } | undefined
  return row?.seq === undefined || row.seq === null ? null : seqFromColumn(row.seq)
}

/**
 * Returns the first change that one node stamped after a sequence.
 *
 * @param conn - The connection to read the change log through.
 * @param tableName - The change log table, which has to be a safe identifier.
 * @param nodeId - The node.
 * @param afterSeq - The sequence to look after.
 * @returns The sequence of that change, or `null` when the log holds none.
 * @internal
 */
export async function selectMinNodeChangeSeqAfter(
  conn: SQLiteConnection,
  tableName: string,
  nodeId: string,
  afterSeq: bigint,
): Promise<bigint | null> {
  assertSafeIdentifier(tableName)
  const stmt = await conn.prepare(
    `SELECT seq FROM "${tableName}" WHERE node_id = ? AND seq > ? ORDER BY node_id, seq LIMIT 1`,
  )
  const row = (await stmt.get(nodeId, afterSeq.toString())) as { seq?: unknown } | undefined
  return row === undefined ? null : seqFromColumn(row.seq)
}

/**
 * Returns the last change that one node stamped at or below a sequence.
 *
 * @param conn - The connection to read the change log through.
 * @param tableName - The change log table, which has to be a safe identifier.
 * @param nodeId - The node.
 * @param throughSeq - The highest sequence to consider.
 * @returns The sequence of that change, or `null` when the log holds none.
 * @internal
 */
export async function selectMaxNodeChangeSeqThrough(
  conn: SQLiteConnection,
  tableName: string,
  nodeId: string,
  throughSeq: bigint,
): Promise<bigint | null> {
  assertSafeIdentifier(tableName)
  const stmt = await conn.prepare(
    `SELECT seq FROM "${tableName}" WHERE node_id = ? AND seq <= ? ORDER BY node_id DESC, seq DESC LIMIT 1`,
  )
  const row = (await stmt.get(nodeId, throughSeq.toString())) as { seq?: unknown } | undefined
  return row === undefined ? null : seqFromColumn(row.seq)
}

/**
 * Returns whether the log holds a change with the ID of a node other than the database itself, such as a replication
 * engine that uses the file at other times.
 *
 * @param conn - The connection to read the change log through.
 * @param tableName - The change log table, which has to be a safe identifier.
 * @param databaseNodeId - The ID with which the database stamps the writes that it takes without an engine, or the
 * empty string when it has none.
 * @returns `true` when the log holds such a change.
 * @internal
 */
export async function selectOtherNodeChangeExists(
  conn: SQLiteConnection,
  tableName: string,
  databaseNodeId: string,
): Promise<boolean> {
  assertSafeIdentifier(tableName)
  const stmt = await conn.prepare(
    `SELECT EXISTS (SELECT 1 FROM "${tableName}" WHERE node_id > '' AND node_id < ?)
       OR EXISTS (SELECT 1 FROM "${tableName}" WHERE node_id > ?) AS present`,
  )
  const row = await stmt.get<{ present: number | bigint }>(databaseNodeId, databaseNodeId)
  return Number(row?.present ?? 0) === 1
}

/**
 * Takes SQLite's write lock for the open transaction without changing the file, so that no other process can write
 * between the transaction's reads and its first delete, which SQLite would then refuse with `SQLITE_BUSY_SNAPSHOT`.
 *
 * @param conn - The writer connection, whose transaction has read nothing yet.
 * @param tableName - The change log table, which has to be a safe identifier.
 * @internal
 */
export async function lockChangesForDelete(conn: SQLiteConnection, tableName: string): Promise<void> {
  assertSafeIdentifier(tableName)
  await (await conn.prepare(`DELETE FROM "${tableName}" WHERE 0`)).run()
}

/**
 * Deletes every change at or below a sequence.
 *
 * @param conn - The writer connection.
 * @param tableName - The change log table, which has to be a safe identifier.
 * @param seq - The highest sequence to delete.
 * @returns The number of changes deleted.
 * @internal
 */
export async function deleteChangesUpToSeq(conn: SQLiteConnection, tableName: string, seq: bigint): Promise<number> {
  assertSafeIdentifier(tableName)
  const stmt = await conn.prepare(`DELETE FROM "${tableName}" WHERE seq <= ?`)
  return (await stmt.run(seq.toString())).changes
}

/**
 * Returns the sequence just below the oldest change in the log, after which the log holds every change that the
 * database has recorded.
 *
 * @param conn - The connection to read the change log through.
 * @param tableName - The change log table.
 * @returns That sequence, which is the highest sequence that the log has ever assigned when the log is empty.
 * @internal
 */
export async function selectSeqBeforeOldestChange(conn: SQLiteConnection, tableName: string): Promise<bigint> {
  const stmt = await conn.prepare(selectMinChangeSeqSql(tableName))
  const row = (await stmt.get()) as { seq?: unknown } | undefined
  if (row?.seq === undefined || row.seq === null) return selectMaxAssignedChangeSeq(conn, tableName)
  return seqFromColumn(row.seq) - 1n
}
