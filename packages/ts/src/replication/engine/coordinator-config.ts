import { AuthorityError, TopologyError } from '../errors.js'
import type { ReplicationConfig } from '../types.js'
import { COORDINATOR_ENDPOINTS_REFUSAL, COORDINATOR_SESSION_RENEWAL_FLOOR_MS } from './constants.js'
export function assertCoordinatorModeConfig(config: ReplicationConfig): void {
  if (!config.coordinator) return
  if (!config.nodeId) {
    throw new AuthorityError('Coordinator mode requires a stable persisted nodeId')
  }
  const lagMs = config.coordinator.maxReplicaLagMs
  if (lagMs !== undefined && (!Number.isSafeInteger(lagMs) || lagMs <= 0)) {
    throw new RangeError('coordinator.maxReplicaLagMs must be a positive safe integer')
  }
  const sessionTtlMs = config.coordinator.sessionTtlMs
  if (
    sessionTtlMs !== undefined &&
    (!Number.isSafeInteger(sessionTtlMs) || sessionTtlMs <= COORDINATOR_SESSION_RENEWAL_FLOOR_MS)
  ) {
    throw new RangeError(
      `coordinator.sessionTtlMs must be a safe integer above ${COORDINATOR_SESSION_RENEWAL_FLOOR_MS}, because a node renews its session at most once every ${COORDINATOR_SESSION_RENEWAL_FLOOR_MS} ms, so a shorter lease lapses between renewals`,
    )
  }
  if (config.transportConfig?.endpoints !== undefined) {
    throw new TopologyError(COORDINATOR_ENDPOINTS_REFUSAL)
  }
}
