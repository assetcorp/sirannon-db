import { createHash } from 'node:crypto'
import type { GroupEntry } from '../../core/storage/group.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import type { ReplicationEngine } from '../engine/engine.js'

const DATABASE_ID_BYTES = 16

/**
 * Returns how a node of a group without page replication moves its copy into the object store. A node that loses its
 * disk finds its earlier copy there under the same database ID, and it can replace that copy once the primary counts it
 * as in sync. A primary keeps such a copy, because the store can then hold rows that the whole group lacks.
 *
 * @param engine - The engine of the node.
 * @param state - The state of the group.
 * @returns The entry, or `undefined` for an engine without a coordinator.
 * @internal
 */
export function memberCopyEntry(engine: ReplicationEngine, state: ReplicationGroupState): GroupEntry | undefined {
  const { coordinator } = engine.config
  if (coordinator === undefined) return undefined
  const { nodeId } = engine
  const member = JSON.stringify([coordinator.clusterId, coordinator.groupId, nodeId])
  return {
    databaseId: createHash('sha256').update(member).digest().subarray(0, DATABASE_ID_BYTES).toString('hex'),
    replacesCopy: state.currentPrimary?.nodeId !== nodeId && state.inSyncNodeIds.includes(nodeId),
  }
}
