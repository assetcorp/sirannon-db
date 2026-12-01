import type { ReplicationGroupState } from '../coordinator/types.js'
import { AuthorityReads } from '../node/authority-reads.js'
import type { CoordinatorModeConfig } from '../types.js'
import type { ReplicationEngine } from './engine.js'

const privateReads = new WeakMap<ReplicationEngine, AuthorityReads>()

/**
 * Reads the group state under the single-group engine's current session.
 * @param engine - The local engine.
 * @param config - The group's coordinator and identity.
 * @returns The state at a revision that follows the caller's request.
 * @internal
 */
export function readPrivateGroup(
  engine: ReplicationEngine,
  config: CoordinatorModeConfig,
): Promise<ReplicationGroupState | null> {
  let reads = privateReads.get(engine)
  if (!reads) {
    const read = config.coordinator.getGroupForSession?.bind(config.coordinator)
    if (!read) return config.coordinator.getReplicationGroupState(config.clusterId, config.groupId)
    reads = new AuthorityReads(
      { readAuthority: async ([id], node, lease) => new Map([[id, await read(config.clusterId, id, node, lease)]]) },
      engine.nodeId,
      () => engine.nodeSessionLeaseId,
    )
    privateReads.set(engine, reads)
  }
  return reads.read(config.groupId)
}
