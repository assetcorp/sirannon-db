import type { ReplicationGroupState } from '../coordinator/types.js'
import type { ReplicationEngine } from './engine.js'

function servesMajorityReads({ nodeId }: ReplicationEngine, state: ReplicationGroupState | null): boolean {
  if (!state?.inSyncNodeIds.includes(nodeId)) return false
  return !state.drainingNodeIds.includes(nodeId) && !state.repairingNodeIds.includes(nodeId)
}

/**
 * Tells the database that this node serves `majority` reads, when the group state that the engine records allows them
 * and the state before it refuses them.
 *
 * @param engine - The node's engine, which holds the new group state.
 * @param previous - The group state that the engine holds before the change.
 *
 * @internal
 */
export function noteReturnToReads(engine: ReplicationEngine, previous: ReplicationGroupState | null): void {
  if (servesMajorityReads(engine, previous) || !servesMajorityReads(engine, engine.coordinatorState)) return
  engine.database.noteReadsServed()
}
