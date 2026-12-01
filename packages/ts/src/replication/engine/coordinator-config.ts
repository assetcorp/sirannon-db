import { AuthorityError, TopologyError } from '../errors.js'
import type { ReplicationConfig } from '../types.js'
import { COORDINATOR_ENDPOINTS_REFUSAL, COORDINATOR_SESSION_RENEWAL_FLOOR_MS } from './constants.js'
/**
 * Refuses a replication config that coordinator mode cannot run with: one without a stable node ID, and one that
 * configures peer addresses, which coordinator mode takes from the members' sessions, one with a replica lag limit
 * that is not a positive whole number of milliseconds, and one with a session lease of 1,000 ms or less, which lapses
 * before the node's next renewal.
 *
 * @param config - The replication config that the engine receives.
 * @throws AuthorityError when coordinator mode has no `nodeId`.
 * @throws TopologyError when coordinator mode has `transportConfig.endpoints`.
 * @throws RangeError when `coordinator.maxReplicaLagMs` is not a positive safe integer, or when
 * `coordinator.sessionTtlMs` is not a safe integer above 1,000.
 *
 * @internal
 */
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
