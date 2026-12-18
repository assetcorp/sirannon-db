import { selectMetaValue } from '../../core/system-catalog/meta-table.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import type { ReplicationEngine } from '../engine/engine.js'
import { ReplicationError } from '../errors.js'
import { PAGE_BASE } from './base.js'

/**
 * Returns the group's page snapshot ID, which this node reads from its file when the group's record lacks it because a
 * release before feature level 6 rewrote the record.
 *
 * Only the primary that the record names may restore the ID, and only while it holds primary authority under the
 * session lease that the record bound to it in the in-sync set. Every in-sync voter holds every write that the primary
 * confirmed, so the named primary holds every write confirmed at `majority` or `all`. A node that restarted holds a new
 * session lease, so a node whose file a restart replaced cannot restore the record.
 *
 * @param engine - The node's engine.
 * @param state - The group state that the node holds.
 * @returns The ID that the record holds, or the ID that this node's file holds when the record lacks one.
 * @throws ReplicationError when the record lacks the ID and this node may not restore it, or when its file holds no
 * page snapshot.
 * @internal
 */
export async function groupPageSnapshot(engine: ReplicationEngine, state: ReplicationGroupState): Promise<string> {
  if (state.pageSnapshotId) return state.pageSnapshotId
  const nodeId = engine.nodeId
  const lease = engine.host?.liveLease
  if (
    state.currentPrimary?.nodeId !== nodeId ||
    !engine.coordinatorAuthority ||
    !lease ||
    state.inSyncSessionLeases?.[nodeId] !== lease ||
    !state.inSyncNodeIds.includes(nodeId) ||
    state.repairingNodeIds.includes(nodeId) ||
    state.faultedNodeIds.includes(nodeId) ||
    engine.inSync.restartProof
  )
    throw new ReplicationError(
      "The group's coordinator record lacks its page snapshot ID, which a release before feature level 6 drops when it " +
        'rewrites the record, so the group serves no writes until a current primary that holds its in-sync session ' +
        'restores the ID or an operator names a primary with setReplicationGroupState',
      'REPLICATION_ERROR',
      { groupId: state.groupId, primaryTerm: state.primaryTerm, primary: state.currentPrimary?.nodeId ?? null },
    )
  const id = await selectMetaValue(engine.writerConn, PAGE_BASE)
  if (!id || !/^[0-9a-f]{32}$/.test(id))
    throw new ReplicationError(
      "The primary's file holds no page snapshot to restore to the group's record",
      'REPLICATION_ERROR',
      { groupId: state.groupId, primaryTerm: state.primaryTerm },
    )
  return id
}
