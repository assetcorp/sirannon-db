import type { CoordinatorWatchDisposer, RegisterNodeSessionInput, ReplicationGroupState } from '../coordinator/types.js'
import { CoordinatorError, ProtocolVersionMismatchError, TopologyError } from '../errors.js'
import type { CoordinatorModeConfig } from '../types.js'
import { reportPositionForAdmission } from './admission-report.js'
import {
  COORDINATOR_SESSION_RENEWAL_FLOOR_MS,
  DEFAULT_COORDINATOR_SESSION_TTL_MS,
  FIRST_PRIMARY_TERM,
  REPLICA_LAG_CHECK_INTERVAL_MS,
  SUPPORTED_FEATURE_LEVEL,
} from './constants.js'
import { startControllerLoop, stopControllerLeaseWatch } from './controller-loop.js'
import {
  applyCoordinatorState,
  errorDetails,
  hasCurrentPrimaryAuthorityFor,
  noteCoordinatorContact,
} from './coordinator-authority.js'
import {
  admitRejoinedNodeIfReady,
  handleFormerPrimaryDemotion,
  reconcileInSyncSet,
  recordQuarantineIfFaulted,
  startCoordinatorRejoinSyncIfReady,
} from './coordinator-membership.js'
import type { ReplicationEngine } from './engine.js'
import { keepTermHistoryCurrent } from './history-anchor.js'
import { removeLaggingReplicas } from './in-sync-lag.js'
import { applyCoordinatorRestartRules } from './local-membership.js'
import { refreshMemberAddresses } from './member-addresses.js'
import { applyRegistryMigrations } from './replicated-migrations.js'
import { reportEngineError } from './report-error.js'
import { beginRestartProof, checkRestartProof } from './restart-proof.js'
import {
  ensurePrimaryTermStart,
  forgetUnheldFirstPrimaryTermStart,
  recordFirstPrimaryTermStart,
} from './term-history.js'
import { unrefTimer } from './timers.js'

const IN_SYNC_RECONCILE_INTERVAL_MS = 1_000
const MEMBER_ADDRESS_REFRESH_INTERVAL_MS = 5_000

function localCoordinatorPrimary(engine: ReplicationEngine): { nodeId: string; endpoint?: string } {
  const endpoint = engine.config.coordinator?.endpoint
  return endpoint ? { nodeId: engine.nodeId, endpoint } : { nodeId: engine.nodeId }
}

function assertSupportedFeatureLevel(engine: ReplicationEngine, state: ReplicationGroupState): void {
  const supported = engine.host ? 4 : SUPPORTED_FEATURE_LEVEL
  if (state.featureLevel <= supported) {
    if (state.retiredToClusterId !== undefined)
      throw new TopologyError(`Replication group moved to cluster '${state.retiredToClusterId}'`)
    return
  }
  throw new ProtocolVersionMismatchError(
    `Replication group '${state.groupId}' runs at feature level ${state.featureLevel}, and this node supports levels up to ${supported}`,
    {
      ...errorDetails(engine, state),
      groupFeatureLevel: state.featureLevel,
      supportedFeatureLevel: supported,
    },
  )
}

function sessionRegistration(
  engine: ReplicationEngine,
  config: CoordinatorModeConfig,
  state: ReplicationGroupState,
  ttlMs: number,
): RegisterNodeSessionInput {
  return {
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
  }
}

async function openReplicationGroup(
  engine: ReplicationEngine,
  config: CoordinatorModeConfig,
): Promise<{ state: ReplicationGroupState; created: boolean } | null> {
  const coordinator = config.coordinator
  const existing = await coordinator.getReplicationGroupState(config.clusterId, config.groupId)
  if (existing) return { state: existing, created: false }
  if (engine.host && engine.config.topology.role !== 'primary') return null
  if (config.votingDataBearingNodeIds) {
    const createsAsPrimary = engine.config.topology.role === 'primary'
    if (createsAsPrimary) await recordFirstPrimaryTermStart(engine, config.votingDataBearingNodeIds)
    const opened = await coordinator.createReplicationGroupState({
      clusterId: config.clusterId,
      groupId: config.groupId,
      votingDataBearingNodeIds: config.votingDataBearingNodeIds,
      currentPrimary: createsAsPrimary ? localCoordinatorPrimary(engine) : null,
      primaryTerm: FIRST_PRIMARY_TERM,
      inSyncNodeIds: [engine.nodeId],
      compatibility: config.compatibility,
      featureLevel: engine.host ? 4 : SUPPORTED_FEATURE_LEVEL,
      ...(engine.host?.lease ? { inSyncSessionLeases: { [engine.nodeId]: engine.host.lease } } : {}),
    })
    if (opened.state) return { state: opened.state, created: opened.created }
  }
  throw new CoordinatorError(`Replication group '${config.groupId}' is not registered`)
}

export async function startCoordinatorMode(engine: ReplicationEngine): Promise<void> {
  const config = engine.config.coordinator
  if (!config) return

  const coordinator = config.coordinator
  engine.coordinatorDemotionHandler = next => demoteFormerPrimary(engine, next)
  if (engine.host) engine.nodeSessionLeaseId = engine.host.lease
  const opened = await openReplicationGroup(engine, config)
  if (!opened) {
    if (!engine.host) throw new CoordinatorError('The replication group has no primary')
    engine.coordinatorAuthority = false
    engine.coordinatorWatchDisposer = engine.host.listen(engine, next => handleCoordinatorStateUpdate(engine, next))
    startInSyncReconcileLoop(engine)
    return
  }
  assertSupportedFeatureLevel(engine, opened.state)
  if (!opened.created) await forgetUnheldFirstPrimaryTermStart(engine, opened.state)
  noteCoordinatorContact(engine)
  if (engine.host && opened.state.featureLevel !== 4)
    throw new CoordinatorError('A shared node requires a feature level 4 group')
  if (engine.host) opened.state = engine.host.project(opened.state)
  engine.coordinatorState = opened.state
  engine.coordinatorAuthority = hasCurrentPrimaryAuthorityFor(engine, opened.state)
  if (!opened.created) await beginRestartProof(engine, await applyCoordinatorRestartRules(engine, opened.state))
  const state = engine.coordinatorState ?? opened.state
  engine.memberAddresses.noteGroupState(state)
  if (opened.created) {
    await ensurePrimaryTermStart(engine).catch((err: unknown) =>
      reportEngineError(engine, err, 'primary-term-start', true),
    )
  }

  if (engine.host) {
    engine.coordinatorWatchDisposer = engine.host.listen(engine, next => handleCoordinatorStateUpdate(engine, next))
    startInSyncReconcileLoop(engine)
    return
  }
  const registration = sessionRegistration(engine, config, state, sessionTtlMs(config))
  const session = await coordinator.registerNodeSession(registration)
  engine.nodeSessionLeaseId = session.lease.id
  engine.nodeSessionVoting = registration.voting ?? null
  noteCoordinatorContact(engine)

  engine.coordinatorWatchDisposer = await coordinator.watchReplicationGroup(config.clusterId, config.groupId, next => {
    handleCoordinatorStateUpdate(engine, next)
  })

  if (coordinator.watchNodeSessions) {
    engine.nodeSessionWatchDisposer = await coordinator.watchNodeSessions(config.clusterId, liveNodeIds => {
      engine.liveNodeIds = [...liveNodeIds]
      engine.memberAddresses.markStale()
    })
  }

  observeSession(engine, session.lease.id)
  startCoordinatorLeaseRenewal(engine)
  startInSyncReconcileLoop(engine)
  await startControllerLoop(engine)
}

function sessionTtlMs(config: CoordinatorModeConfig): number {
  return config.sessionTtlMs ?? DEFAULT_COORDINATOR_SESSION_TTL_MS
}

function startInSyncReconcileLoop(engine: ReplicationEngine): void {
  const timer = setInterval(() => {
    void applyRegistryMigrations(engine).catch(error => reportEngineError(engine, error, 'registry-migrations', true))
    keepTermHistoryCurrent(engine)
    checkRestartProof(engine).catch((err: unknown) => reportEngineError(engine, err, 'restart-proof-check', true))
    reconcileInSyncSet(engine).catch((err: unknown) =>
      reportEngineError(engine, err, 'coordinator-in-sync-reconcile', true),
    )
    reportPositionForAdmission(engine).catch((err: unknown) =>
      reportEngineError(engine, err, 'coordinator-admission-report', true),
    )
    keepRejoinCurrent(engine)
    keepMemberSessionsCurrent(engine)
  }, IN_SYNC_RECONCILE_INTERVAL_MS)
  unrefTimer(timer)
  engine.inSync.reconcileTimer = timer
  const lagTimer = setInterval(() => {
    removeLaggingReplicas(engine).catch((err: unknown) =>
      reportEngineError(engine, err, 'coordinator-lagging-replica-removal', true),
    )
  }, REPLICA_LAG_CHECK_INTERVAL_MS)
  unrefTimer(lagTimer)
  engine.inSync.lagTimer = lagTimer
}

function keepMemberSessionsCurrent(engine: ReplicationEngine): void {
  const config = engine.config.coordinator
  const state = engine.coordinatorState
  if (!config || !state || !engine.running) return
  const addresses = engine.memberAddresses
  if (engine.host) {
    if (addresses.stale)
      void refreshMemberAddresses(engine).catch(err =>
        reportEngineError(engine, err, 'coordinator-member-addresses', true),
      )
    return
  }
  const refreshDue = Date.now() - addresses.refreshedAtMs >= MEMBER_ADDRESS_REFRESH_INTERVAL_MS
  if (addresses.stale || refreshDue || !config.coordinator.watchNodeSessions) {
    refreshMemberAddresses(engine).catch((err: unknown) =>
      reportEngineError(engine, err, 'coordinator-member-addresses', true),
    )
  }
  const sessionVoting = engine.nodeSessionVoting
  const voting = state.votingDataBearingNodeIds.includes(engine.nodeId)
  if (sessionVoting === null || sessionVoting === voting || engine.coordinatorSessionRestoring) return
  void restoreCoordinatorSession(engine, sessionTtlMs(config))
}

function handleCoordinatorStateUpdate(engine: ReplicationEngine, next: ReplicationGroupState): void {
  recordQuarantine(engine, next)
  engine.memberAddresses.noteGroupState(next)
  if (applyCoordinatorState(engine, next)) return
  keepTermHistoryCurrent(engine)
  keepRejoinCurrent(engine)
}

function recordQuarantine(engine: ReplicationEngine, state: ReplicationGroupState): void {
  if (!engine.running) return
  recordQuarantineIfFaulted(engine, state).catch((err: unknown) =>
    reportEngineError(engine, err, 'coordinator-quarantine-record', true),
  )
}

function keepRejoinCurrent(engine: ReplicationEngine): void {
  const state = engine.coordinatorState
  if (!state) return
  recordQuarantine(engine, state)
  startCoordinatorRejoinSyncIfReady(engine, state)
  admitRejoinedNodeIfReady(engine).catch((err: unknown) =>
    reportEngineError(engine, err, 'coordinator-rejoin-admission', true),
  )
}

function demoteFormerPrimary(engine: ReplicationEngine, next: ReplicationGroupState): void {
  if (!engine.running) return
  handleFormerPrimaryDemotion(engine, next).catch((err: unknown) =>
    reportEngineError(engine, err, 'coordinator-former-primary-demotion', false),
  )
}

const observers = new WeakMap<ReplicationEngine, CoordinatorWatchDisposer>()

function observeSession(engine: ReplicationEngine, id: string): void {
  const coordinator = engine.config.coordinator?.coordinator
  if (!coordinator?.observeLease) return
  const stop = coordinator.observeLease(
    id,
    () => {
      if (engine.running && engine.nodeSessionLeaseId === id) noteCoordinatorContact(engine)
    },
    () => {
      if (engine.nodeSessionLeaseId !== id) return
      engine.nodeSessionLeaseId = null
      engine.coordinatorAuthority = false
      engine.peerTracker.recheckWaiters()
      observers.delete(engine)
      void stop()
    },
  )
  observers.set(engine, stop)
}

function startCoordinatorLeaseRenewal(engine: ReplicationEngine): void {
  const config = engine.config.coordinator
  if (!config || !engine.nodeSessionLeaseId) return
  const ttlMs = config.sessionTtlMs ?? DEFAULT_COORDINATOR_SESSION_TTL_MS
  const timer = setInterval(
    () => {
      void keepCoordinatorSessionAlive(engine, ttlMs)
    },
    Math.max(COORDINATOR_SESSION_RENEWAL_FLOOR_MS, Math.floor(ttlMs / 3)),
  )
  unrefTimer(timer)
  engine.coordinatorLeaseTimer = timer
}

function applyAuthorityFromKnownState(engine: ReplicationEngine): void {
  const state = engine.coordinatorState
  engine.coordinatorAuthority = state ? hasCurrentPrimaryAuthorityFor(engine, state) : false
}

async function keepCoordinatorSessionAlive(engine: ReplicationEngine, ttlMs: number): Promise<void> {
  const config = engine.config.coordinator
  if (!config || !engine.running || engine.coordinatorSessionRestoring) return

  const leaseId = engine.nodeSessionLeaseId
  if (leaseId) {
    if (observers.has(engine)) return
    try {
      if (await config.coordinator.renewLease(leaseId, ttlMs)) {
        noteCoordinatorContact(engine)
        applyAuthorityFromKnownState(engine)
        return
      }
    } catch (err: unknown) {
      engine.coordinatorAuthority = false
      reportEngineError(engine, err, 'coordinator-session-renew', true)
      return
    }
  }

  engine.coordinatorAuthority = false
  engine.nodeSessionLeaseId = null
  await restoreCoordinatorSession(engine, ttlMs)
}

async function restoreCoordinatorSession(engine: ReplicationEngine, ttlMs: number): Promise<void> {
  const config = engine.config.coordinator
  if (!config) return

  engine.coordinatorSessionRestoring = true
  try {
    const state = await config.coordinator.getReplicationGroupState(config.clusterId, config.groupId)
    if (!state) {
      throw new CoordinatorError(`Replication group '${config.groupId}' is not registered`)
    }
    assertSupportedFeatureLevel(engine, state)
    const registration = sessionRegistration(engine, config, state, ttlMs)
    const session = await config.coordinator.registerNodeSession(registration)
    if (!engine.running) {
      await config.coordinator.releaseLease(session.lease.id).catch(() => undefined)
      return
    }
    engine.nodeSessionLeaseId = session.lease.id
    observeSession(engine, session.lease.id)
    engine.nodeSessionVoting = registration.voting ?? null
    applyCoordinatorState(engine, state)
  } catch (err: unknown) {
    reportEngineError(engine, err, 'coordinator-session-restore', true)
  } finally {
    engine.coordinatorSessionRestoring = false
  }
}

export function stopCoordinatorTimers(engine: ReplicationEngine): void {
  if (engine.coordinatorLeaseTimer) {
    clearInterval(engine.coordinatorLeaseTimer)
    engine.coordinatorLeaseTimer = null
  }
  if (engine.inSync.reconcileTimer) {
    clearInterval(engine.inSync.reconcileTimer)
    engine.inSync.reconcileTimer = null
  }
  if (engine.inSync.lagTimer) {
    clearInterval(engine.inSync.lagTimer)
    engine.inSync.lagTimer = null
  }
  if (engine.controller.timer) {
    clearInterval(engine.controller.timer)
    engine.controller.timer = null
  }
}

export async function stopCoordinatorMode(engine: ReplicationEngine): Promise<void> {
  const config = engine.config.coordinator
  if (!config) return
  if (engine.coordinatorWatchDisposer) {
    await engine.coordinatorWatchDisposer()
    engine.coordinatorWatchDisposer = null
  }
  if (engine.nodeSessionWatchDisposer) {
    await engine.nodeSessionWatchDisposer()
    engine.nodeSessionWatchDisposer = null
  }
  engine.liveNodeIds = null
  if (engine.host) return
  await observers.get(engine)?.()
  observers.delete(engine)
  await stopControllerLeaseWatch(engine)
  const leaseId = engine.controller.leaseId
  if (leaseId) {
    engine.controller.leaseId = null
    await config.coordinator
      .releaseLease(leaseId)
      .catch((err: unknown) => reportEngineError(engine, err, 'coordinator-controller-release', true))
  }
  await config.coordinator
    .deregisterNodeSession(config.clusterId, engine.nodeId)
    .catch((err: unknown) => reportEngineError(engine, err, 'coordinator-session-deregister', true))
}
