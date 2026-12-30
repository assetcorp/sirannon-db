import type { SQLiteConnection } from '../driver/types.js'
import { COLUMN_VERSIONS_TABLE } from '../internal-tables.js'
import { selectMaxAssignedChangeSeq, selectMinChangeSeqSql, seqFromColumn } from './changes-table.js'
import { type ConvertedRowDelete, ROW_TOMBSTONE_COLUMN, type RowDelete } from './column-versions-table.js'
import { assertSafeIdentifier } from './columns.js'
import { ROW_HOLDS_OLDER_VERSION } from './versions-compaction.js'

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
 * Returns the earliest timestamp among the stamped changes in the change log.
 *
 * @param conn - The connection to read the change log through.
 * @param tableName - The change log table, which has to be a safe identifier.
 * @returns That timestamp, or `null` when the log holds no stamped change.
 * @internal
 */
export async function selectMinChangeHlc(conn: SQLiteConnection, tableName: string): Promise<string | null> {
  assertSafeIdentifier(tableName)
  const stmt = await conn.prepare(`SELECT MIN(hlc) AS hlc FROM "${tableName}" WHERE hlc > ''`)
  const row = (await stmt.get()) as { hlc?: string | null } | undefined
  return row?.hlc ?? null
}

/**
 * Returns the timestamp of the last change before a sequence.
 *
 * @param conn - The connection to read the change log through.
 * @param tableName - The change log table, which has to be a safe identifier.
 * @param seq - The sequence to look before.
 * @returns That timestamp, which is empty for an unstamped change, or `null` when the log holds no earlier change.
 * @internal
 */
export async function selectChangeHlcBeforeSeq(
  conn: SQLiteConnection,
  tableName: string,
  seq: bigint,
): Promise<string | null> {
  assertSafeIdentifier(tableName)
  const stmt = await conn.prepare(`SELECT hlc AS hlc FROM "${tableName}" WHERE seq < ? ORDER BY seq DESC LIMIT 1`)
  return (await stmt.get<{ hlc: string }>(seq.toString()))?.hlc ?? null
}

/**
 * Returns the timestamp of the first change after a sequence.
 *
 * @param conn - The connection to read the change log through.
 * @param tableName - The change log table, which has to be a safe identifier.
 * @param seq - The sequence to look after.
 * @returns That timestamp, which is empty for an unstamped change, or `null` when the log holds no later change.
 * @internal
 */
export async function selectChangeHlcAfterSeq(
  conn: SQLiteConnection,
  tableName: string,
  seq: bigint,
): Promise<string | null> {
  assertSafeIdentifier(tableName)
  const stmt = await conn.prepare(`SELECT hlc AS hlc FROM "${tableName}" WHERE seq > ? ORDER BY seq LIMIT 1`)
  return (await stmt.get<{ hlc: string }>(seq.toString()))?.hlc ?? null
}

/**
 * Returns the stamped deletes among the oldest changes in the log whose row ID the column versions hold in another
 * form. The log keeps the bytes of a binary key, while the versions hold the text into which JavaScript turned them.
 *
 * @param conn - The connection to read the change log through.
 * @param tableName - The change log table, which has to be a safe identifier.
 * @param throughSeq - The highest sequence to consider.
 * @returns The deletes, with each row ID as the text that the versions can hold.
 * @internal
 */
export async function selectConvertedRowDeletesUpToSeq(
  conn: SQLiteConnection,
  tableName: string,
  throughSeq: bigint,
): Promise<ConvertedRowDelete[]> {
  return selectRowDeletes(
    conn,
    tableName,
    throughSeq,
    ` AND NOT EXISTS (
       SELECT 1 FROM ${COLUMN_VERSIONS_TABLE} AS deleted
       WHERE deleted.table_name = change.table_name AND deleted.row_id = change.row_id
         AND deleted.column_name = '${ROW_TOMBSTONE_COLUMN}' AND deleted.hlc >= change.hlc
     )`,
  )
}

/**
 * Returns the stamped deletes among the oldest changes in the log.
 *
 * @param conn - The connection to read the change log through.
 * @param tableName - The change log table, which has to be a safe identifier.
 * @param throughSeq - The highest sequence to consider.
 * @returns The deletes in the order of the log, with each row ID as the text that the versions can hold.
 * @internal
 */
export function selectRowDeletesUpToSeq(
  conn: SQLiteConnection,
  tableName: string,
  throughSeq: bigint,
): Promise<ConvertedRowDelete[]> {
  return selectRowDeletes(conn, tableName, throughSeq, ' ORDER BY change.seq')
}

/**
 * Returns the stamped deletes among the oldest changes in the log whose row can hold a version from before the delete.
 *
 * @param conn - The connection to read the change log through, in a database with row versions.
 * @param tableName - The change log table, which has to be a safe identifier.
 * @param throughSeq - The highest sequence to consider.
 * @returns The deletes in the order of the log, with each row ID as the text that the versions can hold.
 * @internal
 */
export function selectRowDeletesWithOlderVersions(
  conn: SQLiteConnection,
  tableName: string,
  throughSeq: bigint,
): Promise<ConvertedRowDelete[]> {
  return selectRowDeletes(conn, tableName, throughSeq, ` AND ${ROW_HOLDS_OLDER_VERSION} ORDER BY change.seq`)
}

async function selectRowDeletes(
  conn: SQLiteConnection,
  tableName: string,
  throughSeq: bigint,
  condition: string,
): Promise<ConvertedRowDelete[]> {
  assertSafeIdentifier(tableName)
  const stmt = await conn.prepare(
    `SELECT change.table_name AS tableName, CAST(change.row_id AS TEXT) AS rowId, change.hlc AS hlc,
       CASE WHEN typeof(change.row_id) = 'blob' THEN change.row_id END AS bytes
     FROM "${tableName}" AS change
     WHERE change.seq <= ? AND change.operation = 'DELETE' AND change.hlc > ''${condition}`,
  )
  const rows = await stmt.all<RowDelete & { bytes: Uint8Array | null }>(throughSeq.toString())
  return rows.map(({ bytes, ...row }) => ({ ...row, listedRowId: bytes === null ? null : Array.from(bytes).join() }))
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
