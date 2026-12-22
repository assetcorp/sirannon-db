import type { SQLiteConnection } from '../../core/driver/types.js'
import { CHANGES_TABLE } from '../../core/internal-tables.js'
import {
  selectHistoryBase,
  selectHistoryTransaction,
  selectMaxHistoryChangeSeq,
  selectNewestHistoryChange,
  selectSeqBeforeOldestChange,
} from '../../core/system-catalog/index.js'
import type { SyncHistoryPoint } from '../types.js'

/**
 * Returns the position in this node's change log that covers all of the history that the node holds: the newest history
 * change in the log or, once pruning or a full copy has left the log without history, the position just below the
 * oldest change in the log.
 *
 * @param conn - The connection to read through.
 * @param origins - The IDs of the group members whose changes form the history.
 * @returns That position, or zero when the node holds no history.
 *
 * @internal
 */
export async function selectHistoryPosition(conn: SQLiteConnection, origins: readonly string[]): Promise<bigint> {
  const logged = await selectMaxHistoryChangeSeq(conn, CHANGES_TABLE, origins)
  if (logged > 0n || (await selectHistoryBase(conn)) === null) return logged
  return selectSeqBeforeOldestChange(conn, CHANGES_TABLE)
}

/**
 * Returns the newest history transaction that a connection sees, which a full copy names so that the joiner can later
 * resume its history from the copy.
 *
 * @param conn - The connection that holds the copy's read snapshot.
 * @param origins - The IDs of the group members whose changes form the history.
 * @returns That transaction, which this node's history base names once its log holds no history, or undefined when the
 * node holds no history.
 *
 * @internal
 */
export async function selectCopyHistoryPoint(
  conn: SQLiteConnection,
  origins: readonly string[],
): Promise<SyncHistoryPoint | undefined> {
  const newest =
    (await selectNewestHistoryChange(conn, CHANGES_TABLE, origins)) ?? (await selectHistoryBase(conn)) ?? undefined
  return newest && { hlc: newest.hlc, txId: newest.txId }
}

/**
 * Returns the last transaction that this primary shares with a joiner, and the position in this node's log after which
 * the log holds the rest of the group's history.
 *
 * The shared transaction is the joiner's newest one when this node's log or its history base names it. Otherwise it is
 * the newest transaction from before this node's term that is older than the joiner's newest one.
 *
 * @param conn - The connection to read through.
 * @param origins - The IDs of the group members whose changes form the history.
 * @param tail - The joiner's newest history transaction.
 * @param termStartSeq - The position at which this node's term as primary began.
 * @returns The transaction and the position, or null when this node has pruned the history that the joiner lacks.
 *
 * @internal
 */
export async function selectSharedHistoryPoint(
  conn: SQLiteConnection,
  origins: readonly string[],
  tail: SyncHistoryPoint,
  termStartSeq: bigint,
): Promise<{ point: SyncHistoryPoint; seq: bigint } | null> {
  const held = await selectHistoryTransaction(conn, CHANGES_TABLE, tail.txId)
  if (held !== null) return { point: { hlc: held.hlc, txId: held.txId }, seq: held.seq }

  const base = await selectHistoryBase(conn)
  const beforeLog = await selectSeqBeforeOldestChange(conn, CHANGES_TABLE)
  if (base !== null && base.txId === tail.txId) return { point: base, seq: beforeLog }

  const shared = await selectNewestHistoryChange(conn, CHANGES_TABLE, origins, {
    maxSeq: termStartSeq,
    beforeHlc: tail.hlc,
  })
  if (shared !== null) return { point: { hlc: shared.hlc, txId: shared.txId }, seq: shared.seq }
  return base !== null && base.hlc < tail.hlc && beforeLog <= termStartSeq ? { point: base, seq: beforeLog } : null
}
