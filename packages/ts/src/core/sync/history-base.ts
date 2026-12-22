import type { SQLiteConnection } from '../driver/types.js'
import { CHANGES_TABLE, PEER_STATE_TABLE } from '../internal-tables.js'
import {
  selectHistoryBase,
  selectLastHistoryChange,
  selectMaxNodeChangeSeqThrough,
  selectStaticLogRecord,
  selectTableExists,
  upsertHistoryBase,
  upsertStaticLogRecord,
} from '../system-catalog/index.js'

/**
 * Records the last history transaction among the changes that a transaction is about to delete as this node's history
 * base, so that the node can still say which transaction of the replication group's history it holds once its change
 * log is empty. A base that a later timestamp marks stays.
 *
 * @param tx - The connection of the transaction that deletes the changes.
 * @param through - The highest sequence that the transaction deletes.
 * @param origins - The IDs of the group members whose changes form the history, or `null` to consider every stamped
 * change.
 * @internal
 */
export async function recordDeletedHistory(
  tx: SQLiteConnection,
  through: bigint,
  origins: readonly string[] | null,
): Promise<void> {
  const last = await selectLastHistoryChange(tx, CHANGES_TABLE, through, origins)
  if (last === null) return
  const base = await selectHistoryBase(tx)
  if (base === null || last.hlc > base.hlc) await upsertHistoryBase(tx, { hlc: last.hlc, txId: last.txId })
}

/**
 * Records how much of its history a node of a static topology is about to delete from its change log, so that the node
 * can tell a replica that has yet to receive a deleted change. A database that has never replicated records nothing.
 *
 * @param tx - The connection of the transaction that deletes the changes.
 * @param through - The highest sequence that the transaction deletes.
 * @internal
 */
export async function recordDeletedStaticHistory(tx: SQLiteConnection, through: bigint): Promise<void> {
  const record = await selectStaticLogRecord(tx)
  if (record === null && !(await selectTableExists(tx, PEER_STATE_TABLE))) return
  const nodeId = record?.nodeId ?? null
  const last =
    nodeId === null
      ? (await selectLastHistoryChange(tx, CHANGES_TABLE, through, null))?.seq
      : await selectMaxNodeChangeSeqThrough(tx, CHANGES_TABLE, nodeId, through)
  if (last === undefined || last === null || last <= (record?.deletedThrough ?? 0n)) return
  await upsertStaticLogRecord(tx, { nodeId, deletedThrough: last })
}
