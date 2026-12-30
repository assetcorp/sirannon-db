import type { ReplicationGroupState } from '../coordinator/types.js'
import type { ReplicationEngine } from './engine.js'

/**
 * Returns true when a group state records this node as the primary.
 *
 * @param engine - The node's engine.
 * @param state - The group state to check.
 * @returns False when the state records another node, or no primary.
 *
 * @internal
 */
export function hasCurrentPrimaryAuthorityFor(engine: ReplicationEngine, state: ReplicationGroupState): boolean {
  return state.currentPrimary?.nodeId === engine.nodeId
}

/**
 * Returns true when a group state records this node as the primary and comes from the store that holds the node's
 * session. An operator can restore the coordinator from a backup, and the restored store can record this node as the
 * primary of an earlier term, so the node must register a session in that store before it can hold primary duty there.
 *
 * @param engine - The node's engine.
 * @param state - The group state to check.
 * @returns False when the state records another primary, and when a shared node has no session in the state's store.
 *
 * @internal
 */
export function holdsPrimaryAuthorityFor(engine: ReplicationEngine, state: ReplicationGroupState): boolean {
  return hasCurrentPrimaryAuthorityFor(engine, state) && (!engine.host || engine.host.holdsSessionIn(state.storeId))
}
