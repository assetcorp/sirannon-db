import { selectMaxAssignedChangeSeq } from '../../core/system-catalog/index.js'
import { selectPageCommitVersion } from '../../core/system-catalog/page-commit-version-meta.js'
import {
  COMMIT_VERSION_FEATURE_LEVEL,
  IN_SYNC_ACKNOWLEDGEMENT_FEATURE_LEVEL,
  majorityOf,
} from '../coordinator/group-rules.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { AuthorityError, CoordinatorError } from '../errors.js'
import { DEFAULT_COORDINATOR_SESSION_TTL_MS } from './constants.js'
import { applyCoordinatorState, errorDetails, hasCurrentPrimaryAuthorityFor } from './coordinator-authority.js'
import type { ReplicationEngine } from './engine.js'
import type { RestartProof } from './in-sync-state.js'
import { markLocalNodeRepairing } from './local-membership.js'
import { readPrivateGroup } from './private-authority.js'
import { reportEngineError } from './report-error.js'
import { ensurePrimaryTermStart } from './term-history.js'
import { reportUnsettledRestart } from './unsettled-takeover.js'

function localPrimary(engine: ReplicationEngine): { nodeId: string; endpoint?: string } {
  const endpoint = engine.config.coordinator?.endpoint
  return endpoint ? { nodeId: engine.nodeId, endpoint } : { nodeId: engine.nodeId }
}

function holdsPrimaryDuty(engine: ReplicationEngine, state: ReplicationGroupState): boolean {
  if (!hasCurrentPrimaryAuthorityFor(engine, state)) return false
  return !state.repairingNodeIds.includes(engine.nodeId) && !state.faultedNodeIds.includes(engine.nodeId)
}

function otherVoterIds(engine: ReplicationEngine, state: ReplicationGroupState): string[] {
  return state.votingDataBearingNodeIds.filter(nodeId => nodeId !== engine.nodeId)
}

function reportDeadlineMs(engine: ReplicationEngine): number {
  return Date.now() + (engine.config.coordinator?.sessionTtlMs ?? DEFAULT_COORDINATOR_SESSION_TTL_MS)
}

async function confirmLiveVoters(
  engine: ReplicationEngine,
  proof: RestartProof,
  observed: ReplicationGroupState,
  voters: string[],
  deadlineMs: number,
): Promise<void> {
  const config = engine.config.coordinator
  const session = engine.nodeSessionLeaseId
  if (!config || !session) return
  for (const id of voters) proof.checkingVoters.add(id)
  try {
    const state = await readPrivateGroup(engine, config)
    if (!engine.running || engine.inSync.restartProof !== proof || engine.nodeSessionLeaseId !== session) return
    if (!state || state.storeId !== observed.storeId || engine.coordinatorState?.storeId !== observed.storeId) return
    applyCoordinatorState(engine, state)
    const current = engine.coordinatorState
    if (!current || current.primaryTerm !== observed.primaryTerm || !holdsPrimaryDuty(engine, current)) return
    if (voters.some(id => current.votingDataBearingNodeIds.includes(id) && current.inSyncNodeIds.includes(id)))
      proof.deadlineMs = Math.min(proof.deadlineMs ?? deadlineMs, deadlineMs)
  } catch (error) {
    if (engine.running && engine.inSync.restartProof === proof)
      reportEngineError(engine, error, 'restart-proof-membership', true)
  } finally {
    for (const id of voters) proof.checkingVoters.delete(id)
  }
}

/**
 * Starts the report deadline when the session watch first shows another in-sync voter during a restart proof.
 *
 * @param engine - The restarted primary whose sessions or group membership changed.
 * @returns Nothing.
 *
 * @internal
 */
export function observeRestartVoters(engine: ReplicationEngine): void {
  const proof = engine.inSync.restartProof
  const state = engine.coordinatorState
  const live = engine.liveNodeIds
  if (!proof || proof.settling || proof.deadlineMs !== null || !state || !live) return
  const voters = otherVoterIds(engine, state).filter(
    id => state.inSyncNodeIds.includes(id) && live.includes(id) && !proof.checkingVoters.has(id),
  )
  if (voters.length === 0) return
  const deadlineMs = reportDeadlineMs(engine)
  if (engine.host) proof.deadlineMs = deadlineMs
  else void confirmLiveVoters(engine, proof, state, voters, deadlineMs)
}

async function advanceOwnTerm(
  engine: ReplicationEngine,
  state: ReplicationGroupState,
  proof: RestartProof,
): Promise<void> {
  const config = engine.config.coordinator
  if (!config || engine.inSync.restartProof !== proof) return
  if (engine.host && (!proof.sessionLease || engine.host.liveLease !== proof.sessionLease))
    throw new AuthorityError('The primary restart proof lost its node session', 'AUTHORITY_LOST')
  const result = await config.coordinator.compareAndAdvancePrimaryTerm({
    clusterId: config.clusterId,
    groupId: config.groupId,
    expectedPrimaryTerm: state.primaryTerm,
    nextPrimary: localPrimary(engine),
    sessionLeaseId: proof.sessionLease,
  })
  if (engine.inSync.restartProof !== proof) return
  if (!result.state) {
    throw new CoordinatorError(
      'The coordinator holds no state for this replication group, so this restarted primary cannot start a new term',
      errorDetails(engine, state),
    )
  }
  applyCoordinatorState(engine, result.state)
  if (
    !result.advanced &&
    holdsPrimaryDuty(engine, result.state) &&
    (result.state.primaryTerm === state.primaryTerm ||
      (proof.sessionLease && result.state.inSyncSessionLeases?.[engine.nodeId] !== proof.sessionLease))
  )
    throw new CoordinatorError('The group changed during the primary restart proof')
  engine.inSync.restartProof = null
  if (result.advanced) await ensurePrimaryTermStart(engine)
}

function proofOutcome(engine: ReplicationEngine, state: ReplicationGroupState, proof: RestartProof): boolean | null {
  const reportsAtOrBelow = (nodeId: string) => {
    const seq = proof.reports.get(nodeId)
    return seq !== undefined && seq !== null && seq <= proof.highestAssignedSeq
  }
  const reportsHigher = (nodeId: string) => {
    const seq = proof.reports.get(nodeId)
    return seq === null || (seq !== undefined && seq > proof.highestAssignedSeq)
  }
  const voterIds = otherVoterIds(engine, state)
  const inSyncVoterIds = voterIds.filter(nodeId => state.inSyncNodeIds.includes(nodeId))
  if (inSyncVoterIds.length > 0 && !proof.lacksStoreVersion) {
    if (inSyncVoterIds.some(reportsAtOrBelow)) return true
    if (inSyncVoterIds.every(reportsHigher)) return false
    return proof.deadlineMs !== null && Date.now() >= proof.deadlineMs ? false : null
  }
  const eligibleIds = voterIds.filter(
    nodeId => !state.repairingNodeIds.includes(nodeId) && !state.faultedNodeIds.includes(nodeId),
  )
  if (eligibleIds.some(reportsHigher)) return false
  const countedIds = proof.lacksStoreVersion
    ? voterIds.filter(nodeId => !state.faultedNodeIds.includes(nodeId))
    : eligibleIds
  const voterCount = state.votingDataBearingNodeIds.length
  const required = Math.min(voterCount - majorityOf(voterCount) + 1, countedIds.length)
  return countedIds.filter(reportsAtOrBelow).length >= required ? true : null
}

async function settleRestartProof(engine: ReplicationEngine): Promise<void> {
  const proof = engine.inSync.restartProof
  const state = engine.coordinatorState
  if (!proof || proof.settling) return
  if (!state || !holdsPrimaryDuty(engine, state)) {
    engine.inSync.restartProof = null
    return
  }
  const keepsDuty = proofOutcome(engine, state, proof)
  if (keepsDuty === null) return
  proof.settling = true
  try {
    if (keepsDuty) {
      await advanceOwnTerm(engine, state, proof)
      return
    }
    await markLocalNodeRepairing(engine, state)
    engine.inSync.restartProof = null
  } catch (err: unknown) {
    proof.settling = false
    reportEngineError(engine, err, 'restart-proof-settle', true)
  }
}

/**
 * Starts the proof that a restarted primary owes from feature level 2 before it accepts a write: that it lost no write
 * that it acknowledged before the restart. The node keeps primary duty in a new term at once when its group recorded
 * no in-sync majority in the current term, or when the group has no other voter. Otherwise it accepts no write until
 * other voters' position reports settle the proof. From feature level 7, a node whose database records no version from
 * the coordinator's current store waits for the reports whatever the group records, because a restored store can hold
 * an old record of the in-sync set.
 *
 * @param engine - The restarted node's engine.
 * @param state - The group state that the node holds after its restart rules.
 * @returns A promise that settles once the proof has started, or once the node has kept primary duty in a new term.
 * @throws CoordinatorError when the coordinator holds no state for the group.
 *
 * @internal
 */
export async function beginRestartProof(engine: ReplicationEngine, state: ReplicationGroupState): Promise<void> {
  if (!holdsPrimaryDuty(engine, state) || state.featureLevel < IN_SYNC_ACKNOWLEDGEMENT_FEATURE_LEVEL) return
  const sessionLease = engine.host?.liveLease ?? undefined
  const highestAssignedSeq = await selectMaxAssignedChangeSeq(engine.writerConn)
  const lacksStoreVersion =
    state.featureLevel >= COMMIT_VERSION_FEATURE_LEVEL &&
    (await selectPageCommitVersion(engine.writerConn))?.storeId !== state.storeId
  if (engine.host && (!sessionLease || engine.host.liveLease !== sessionLease))
    throw new AuthorityError('The primary restart proof lost its node session', 'AUTHORITY_LOST')
  const proof: RestartProof = {
    sessionLease,
    lacksStoreVersion,
    highestAssignedSeq,
    deadlineMs:
      engine.host || engine.config.coordinator?.coordinator.watchNodeSessions ? null : reportDeadlineMs(engine),
    checkingVoters: new Set(),
    reports: new Map(),
    settling: false,
  }
  engine.inSync.restartProof = proof
  const owesReports = lacksStoreVersion || state.inSyncMajorityTerm >= state.primaryTerm
  if (owesReports && otherVoterIds(engine, state).length > 0) {
    observeRestartVoters(engine)
    return
  }
  proof.settling = true
  try {
    await advanceOwnTerm(engine, state, proof)
  } finally {
    proof.settling = false
  }
}

/**
 * Records one voter's position report towards the restart proof and settles the proof when the reports decide it.
 * While other in-sync voters remain, one of their reports at or below the highest sequence that this node holds keeps
 * primary duty, and higher reports from all of them mark this node repairing. Once no other voter is in sync, the node
 * keeps duty when enough voters that are neither repairing nor faulted report at or below that sequence to include one
 * that held every acknowledged write, and any higher report from them marks it repairing. A node whose database records
 * no version from the coordinator's current store always follows the second rule, and it also counts the repairing
 * voters that report at or below that sequence.
 *
 * @param engine - The restarted primary's engine.
 * @param nodeId - The voter that sent the report.
 * @param appliedSeq - The reported sequence, or null when the history lacks the reported page commit.
 * @returns A promise that settles once the report is recorded, and once any outcome that it decides is recorded.
 *
 * @internal
 */
export async function noteRestartReport(
  engine: ReplicationEngine,
  nodeId: string,
  appliedSeq: bigint | null,
): Promise<void> {
  const proof = engine.inSync.restartProof
  const state = engine.coordinatorState
  if (!proof || !state || nodeId === engine.nodeId || !state.votingDataBearingNodeIds.includes(nodeId)) return
  proof.reports.set(nodeId, appliedSeq)
  await settleRestartProof(engine)
}

/**
 * Settles this restarted primary's proof when voter reports establish its position or the report deadline expires.
 *
 * @param engine - The restarted primary's engine.
 * @returns A promise that settles once any outcome is recorded, or at once while the proof stays open.
 *
 * @internal
 */
export async function checkRestartProof(engine: ReplicationEngine): Promise<void> {
  observeRestartVoters(engine)
  await settleRestartProof(engine)
  reportUnsettledRestart(engine)
}
