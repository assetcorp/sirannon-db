import type { ClusterRecords } from '../coordinator/cluster-records.js'
import { PAGE_FEATURE_LEVEL, SHARED_NODE_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import type { ReplicationEngine } from '../engine/engine.js'

/**
 * Returns whether the node that holds the controller lease runs a release that can damage this node's groups. A
 * controller below level 4 cannot serve shared nodes, and a controller below level 6 rewrites a level 6 group's
 * record without its page replication fields.
 *
 * @param records - The cluster view that the node's session holds, or null or undefined before the first read.
 * @param groups - The groups that the node serves.
 * @returns True when a controller holds the lease and its session registers a level below the one these groups need.
 * @internal
 */
export function controllerIsIncompatible(
  records: ClusterRecords | null | undefined,
  groups: Iterable<ReplicationEngine>,
): boolean {
  const node = records?.controller?.metadata?.nodeId
  const holder = typeof node === 'string' ? node : records?.controller?.holderId
  if (!holder) return false
  const level = records?.sessions.get(holder)?.featureLevel ?? 0
  if (level < SHARED_NODE_FEATURE_LEVEL) return true
  if (level >= PAGE_FEATURE_LEVEL) return false
  for (const engine of groups) if ((engine.coordinatorState?.featureLevel ?? 0) >= PAGE_FEATURE_LEVEL) return true
  return false
}
