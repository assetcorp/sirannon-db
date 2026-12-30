import type { SQLiteConnection } from '../driver/types.js'
import { APPLIED_CHANGES_TABLE, CHANGES_TABLE, PAGE_COMMITS_TABLE, PEER_STATE_TABLE } from '../internal-tables.js'
import { recordDeletedHistory, recordDeletedStaticHistory } from '../sync/history-base.js'
import { NODE_ID_META_KEY } from '../sync/stamper.js'
import {
  selectAppliedSourceExists,
  selectFormerSourceReplicas,
  selectHoldsGroupHistory,
  selectMetaValue,
  selectOtherNodeChangeExists,
  selectPeerAckedSeqs,
  selectSeqBeforeOldestChange,
  selectStaticLogRecord,
  selectTableExists,
} from '../system-catalog/index.js'
import type { ChangeLogGuard } from './change-log-guard.js'

/**
 * Returns the guard of a change log whose database has no replication engine registered, whose file can still belong to
 * a node that replicates it at other times.
 *
 * The guard keeps every change that a replica has yet to confirm, as the file records the confirmations, until the log
 * holds only changes that the database recorded without its engine, which no replica receives. A replica that needs a
 * change that the log has already lost has to take another copy, so the guard keeps nothing for it. The guard keeps the
 * whole log of a file that holds a replication group's history until the database records a change without the group,
 * because the group expects to find that history when the node starts its engine again.
 *
 * @param openedAt - When this process opened the database, in seconds since the Unix epoch.
 * @returns The guard.
 * @internal
 */
export function unreplicatedChangeLog(openedAt: number): ChangeLogGuard {
  return {
    nodeId: null,
    boundary: async (tx, newestExpired) => {
      const belongsToGroup = (await selectTableExists(tx, PAGE_COMMITS_TABLE)) || (await selectHoldsGroupHistory(tx))
      if (belongsToGroup) return newestExpired.changedAt < openedAt ? 0n : null
      const confirmed = await selectLowestConfirmedSeq(tx)
      if (confirmed === null || (await selectSeqBeforeOldestChange(tx, CHANGES_TABLE)) < confirmed) return confirmed
      const databaseNodeId = (await selectMetaValue(tx, NODE_ID_META_KEY)) ?? ''
      return (await selectOtherNodeChangeExists(tx, CHANGES_TABLE, databaseNodeId)) ? confirmed : null
    },
    beforeDelete: async (tx, through) => {
      if (await selectHoldsGroupHistory(tx)) return recordDeletedHistory(tx, through, null)
      return recordDeletedStaticHistory(tx, through)
    },
  }
}

async function selectLowestConfirmedSeq(tx: SQLiteConnection): Promise<bigint | null> {
  if (!(await selectTableExists(tx, PEER_STATE_TABLE))) return null
  const recordsSources = await selectTableExists(tx, APPLIED_CHANGES_TABLE)
  const formerSources = await selectFormerSourceReplicas(tx)
  const deletedThrough = (await selectStaticLogRecord(tx))?.deletedThrough ?? 0n
  let lowest: bigint | null = null
  for (const [peer, seq] of await selectPeerAckedSeqs(tx)) {
    if (seq < deletedThrough || (lowest !== null && seq >= lowest)) continue
    if (recordsSources && !formerSources.includes(peer) && (await selectAppliedSourceExists(tx, peer))) continue
    lowest = seq
  }
  return lowest
}
