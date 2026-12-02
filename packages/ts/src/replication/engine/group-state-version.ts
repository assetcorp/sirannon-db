import { SHARED_NODE_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { ProtocolVersionMismatchError, TopologyError } from '../errors.js'
import { SUPPORTED_FEATURE_LEVEL } from './constants.js'
import type { ReplicationEngine } from './engine.js'
import { abortTransactionStream } from './transaction-stream.js'

const refused = new WeakMap<ReplicationEngine, ReplicationGroupState>()

export function errorDetails(engine: ReplicationEngine, state: ReplicationGroupState | null): Record<string, unknown> {
  return {
    currentPrimary: state?.currentPrimary ?? null,
    primaryTerm: state?.primaryTerm.toString(),
    replicationGroupId: engine.config.coordinator?.groupId,
  }
}

export function assertSupportedFeatureLevel(engine: ReplicationEngine, state: ReplicationGroupState): void {
  const supported = engine.host ? SHARED_NODE_FEATURE_LEVEL : SUPPORTED_FEATURE_LEVEL
  if (!Number.isSafeInteger(state.featureLevel) || state.featureLevel < 1 || state.featureLevel > supported) {
    throw new ProtocolVersionMismatchError(
      `Replication group '${state.groupId}' runs at feature level ${state.featureLevel}, and this node supports levels up to ${supported}`,
      { ...errorDetails(engine, state), groupFeatureLevel: state.featureLevel, supportedFeatureLevel: supported },
    )
  }
  if (state.retiredToClusterId !== undefined)
    throw new TopologyError(`Replication group moved to cluster '${state.retiredToClusterId}'`)
}

export function acceptsGroupState(engine: ReplicationEngine, next: ReplicationGroupState | null): boolean {
  if (!next) return true
  const latest = engine.coordinatorState ?? refused.get(engine)
  if (
    latest &&
    next.storeId === latest.storeId &&
    (next.observedRevision ?? next.version) < (latest.observedRevision ?? latest.version)
  ) {
    if (!engine.coordinatorState) assertSupportedFeatureLevel(engine, latest)
    return false
  }
  try {
    assertSupportedFeatureLevel(engine, next)
  } catch (error) {
    refused.set(engine, next)
    engine.coordinatorState = null
    engine.coordinatorAuthority = false
    void abortTransactionStream(engine)
    engine.peerTracker.recheckWaiters()
    throw error
  }
  if (!engine.coordinatorState) refused.delete(engine)
  return true
}
