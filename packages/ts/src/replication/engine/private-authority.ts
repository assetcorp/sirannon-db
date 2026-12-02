import type { ReplicationGroupState } from '../coordinator/types.js'
import { AuthorityError } from '../errors.js'
import type { CoordinatorModeConfig } from '../types.js'
import { SUPPORTED_FEATURE_LEVEL } from './constants.js'
import type { ReplicationEngine } from './engine.js'

export function registerPrivateSession(
  engine: ReplicationEngine,
  config: CoordinatorModeConfig,
  state: ReplicationGroupState,
  ttlMs: number,
) {
  return config.coordinator.registerNodeSession({
    clusterId: config.clusterId,
    nodeId: engine.nodeId,
    ttlMs,
    endpoint: config.endpoint,
    replicationEndpoint: config.replicationEndpoint,
    groupIds: [config.groupId],
    dataBearing: true,
    voting: state.votingDataBearingNodeIds.includes(engine.nodeId),
    compatibility: config.compatibility,
    featureLevel: SUPPORTED_FEATURE_LEVEL,
  })
}

export async function readPrivateGroup(
  engine: ReplicationEngine,
  config: CoordinatorModeConfig,
): Promise<ReplicationGroupState | null> {
  const { coordinator, clusterId, groupId } = config
  if (!coordinator.getGroupForSession) return coordinator.getReplicationGroupState(clusterId, groupId)
  const lease = engine.nodeSessionLeaseId
  if (!lease) throw new AuthorityError('This node has no live session', 'AUTHORITY_LOST')
  const state = await coordinator.getGroupForSession(clusterId, groupId, engine.nodeId, lease)
  if (engine.nodeSessionLeaseId !== lease)
    throw new AuthorityError('The node session changed during an authority read', 'AUTHORITY_LOST')
  return state
}
