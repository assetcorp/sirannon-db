import type { NodeHealth, NodeHealthReason } from '../../core/types.js'
import { isGroupMember } from '../coordinator/group-rules.js'
import { replicatesPages } from '../coordinator/page-record.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import type { ReplicationStatus, SyncPhase } from '../types.js'
import { effectiveTopologyRole, getCoordinatorRuntimeStatus, isCoordinatorConnected } from './coordinator-authority.js'
import type { ReplicationEngine } from './engine.js'

function isSidelined(state: ReplicationGroupState, nodeId: string): boolean {
  return (
    state.drainingNodeIds.includes(nodeId) ||
    state.repairingNodeIds.includes(nodeId) ||
    state.faultedNodeIds.includes(nodeId)
  )
}

function excludingReason(state: ReplicationGroupState, nodeId: string): NodeHealthReason {
  if (state.drainingNodeIds.includes(nodeId)) return 'draining'
  if (state.faultedNodeIds.includes(nodeId)) return 'faulted'
  return 'sync-pending'
}

function staticHealth(engine: ReplicationEngine, phase: SyncPhase): NodeHealth {
  if (phase !== 'ready') {
    return { state: 'unavailable', reason: 'sync-pending', canRead: false, canWrite: false }
  }
  return { state: 'healthy', reason: 'in-sync', canRead: true, canWrite: engine.config.topology.canWrite() }
}

/**
 * Returns what this node can do at the moment of the call, using only the state that this node holds.
 *
 * @param engine - The engine whose sync phase, group membership, and coordinator connection this function checks.
 * @returns The node's health state, the reason for it, and whether the node can serve a read or accept a write.
 */
export function computeNodeHealth(engine: ReplicationEngine): NodeHealth {
  const phase = engine.syncState.phase
  if (phase === 'syncing' || phase === 'catching-up') {
    return { state: 'syncing', reason: 'sync-pending', canRead: false, canWrite: false }
  }
  if (!engine.isCoordinatorMode()) {
    return staticHealth(engine, phase)
  }

  const state = engine.coordinatorState
  if (!state) {
    return { state: 'unavailable', reason: 'no-group-state', canRead: false, canWrite: false }
  }

  const nodeId = engine.nodeId
  if (!isGroupMember(state, nodeId)) {
    return { state: 'unavailable', reason: 'not-member', canRead: false, canWrite: false }
  }
  const canRead = phase === 'ready' && !isSidelined(state, nodeId)
  const session = engine.host?.liveLease
  const provedSession = !engine.host || (!!session && state.inSyncSessionLeases?.[nodeId] === session)
  const ready = !state.pageUpgrade && (!replicatesPages(state) || engine.history.termStartTerm === state.primaryTerm)
  const canWrite = canRead && ready && engine.coordinatorAuthority && provedSession && !engine.inSync.restartProof

  if (state.repairingNodeIds.includes(nodeId)) {
    return { state: 'repairing', reason: 'repairing', canRead, canWrite }
  }
  if (engine.host && !session) return { state: 'degraded', reason: 'coordinator-unreachable', canRead, canWrite }
  if ((engine.coordinatorAuthority || (engine.host && state.currentPrimary?.nodeId === nodeId)) && !canWrite) {
    return { state: 'failing_over', reason: excludingReason(state, nodeId), canRead, canWrite }
  }
  if (!canRead) {
    return { state: 'unavailable', reason: excludingReason(state, nodeId), canRead, canWrite }
  }
  if (!isCoordinatorConnected(engine)) {
    return { state: 'degraded', reason: 'coordinator-unreachable', canRead, canWrite }
  }
  if (!state.inSyncNodeIds.includes(nodeId)) {
    return { state: 'degraded', reason: 'lagging', canRead, canWrite }
  }
  return { state: 'healthy', reason: 'in-sync', canRead, canWrite }
}

/**
 * Returns this node's replication status, built from the state that the engine holds at the moment of the call.
 *
 * @param engine - The engine whose role, peers, sequence position, sync state, and health the status reports.
 * @returns The status that {@link ReplicationEngine.status} returns.
 */
export function nodeStatus(engine: ReplicationEngine): ReplicationStatus {
  return {
    nodeId: engine.nodeId,
    role: effectiveTopologyRole(engine),
    peers: engine.peerTracker.allPeerStates(),
    localSeq: engine.lastSentSeq,
    replicating: engine.running,
    health: computeNodeHealth(engine),
    syncState: { ...engine.syncState },
    coordinator: getCoordinatorRuntimeStatus(engine),
  }
}
