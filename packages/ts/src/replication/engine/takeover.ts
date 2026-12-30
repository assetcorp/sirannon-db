import { CHANGES_TABLE } from '../../core/internal-tables.js'
import { selectHistoryBase, selectHistoryTransaction } from '../../core/system-catalog/index.js'
import { COMMIT_TERM_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import type { AdmitTakeoverCandidateInput, RecordedHistoryTail } from '../coordinator/takeover-inputs.js'
import {
  awaitsTakeover,
  comparedPosition,
  currentHistoryTail,
  reportsHistoryTail,
  samePosition,
  takeoverWitnesses,
} from '../coordinator/takeover-rules.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { commitTermFields, holdsDurabilityCommit, includesReport } from '../pages/position-reports.js'
import { pageGroups } from '../pages/registry.js'
import { reportPositionForAdmission } from './admission-report.js'
import { applyCoordinatorState } from './coordinator-authority.js'
import type { ReplicationEngine } from './engine.js'
import { selectHistoryTail } from './full-copy-restart.js'
import { servesItsData } from './internal-types.js'
import { noteUnsettledTakeover, reportUnsettledTakeover } from './unsettled-takeover.js'

const attempts = new WeakMap<ReplicationEngine, string>()

function attemptKey(engine: ReplicationEngine, state: ReplicationGroupState, lease: string): string {
  const draining = state.drainingNodeIds.includes(engine.nodeId)
  return `${state.storeId}/${state.version}/${lease}/${draining}`
}

async function holdsHistoryTail(
  engine: ReplicationEngine,
  state: ReplicationGroupState,
  tail: RecordedHistoryTail,
): Promise<boolean> {
  const pages = pageGroups.get(engine)
  if (pages?.active()) {
    if (!tail.pagePosition) return false
    const { commitId, sequence, commitTerm, commitStoreId: storeId } = tail.pagePosition
    const term = commitTerm !== undefined && storeId ? { term: BigInt(commitTerm), storeId } : null
    return includesReport(pages.history, state, { commitId, sequence: BigInt(sequence), term })
  }
  if (tail.txId === undefined) return true
  if ((await selectHistoryTransaction(engine.writerConn, CHANGES_TABLE, tail.txId)) !== null) return true
  return (await selectHistoryBase(engine.writerConn))?.txId === tail.txId
}

async function takeoverProof(
  engine: ReplicationEngine,
  state: ReplicationGroupState,
): Promise<Pick<AdmitTakeoverCandidateInput, 'confirmedNodeIds' | 'holdsDurabilityCommit'> | null> {
  const pages = pageGroups.get(engine)
  const holdsCommit = !pages?.active() || (await holdsDurabilityCommit(pages.history, state))
  if (!holdsCommit && state.featureLevel < COMMIT_TERM_FEATURE_LEVEL) return null
  const { witnesses, required } = takeoverWitnesses(state, engine.nodeId, holdsCommit)
  const confirmedNodeIds: string[] = []
  for (const nodeId of witnesses) {
    const tail = currentHistoryTail(state, nodeId)
    if (tail && (await holdsHistoryTail(engine, state, tail))) confirmedNodeIds.push(nodeId)
  }
  if (confirmedNodeIds.length < required) return null
  return { confirmedNodeIds, ...(pages?.active() ? { holdsDurabilityCommit: holdsCommit } : {}) }
}

async function reportedPosition(
  engine: ReplicationEngine,
  point: { commitId: string; sequence: bigint },
): Promise<NonNullable<RecordedHistoryTail['pagePosition']>> {
  const { commitTerm, commitStoreId } = await commitTermFields(engine.writerConn)
  return {
    commitId: point.commitId,
    sequence: String(point.sequence),
    ...(commitTerm === undefined ? {} : { commitTerm: String(commitTerm), commitStoreId }),
  }
}

async function pursueTakeover(engine: ReplicationEngine, state: ReplicationGroupState): Promise<void> {
  const config = engine.config.coordinator
  const coordinator = config?.coordinator
  const lease = engine.host ? engine.host.liveLease : engine.nodeSessionLeaseId
  if (!config || !coordinator?.recordHistoryTail || !coordinator.admitTakeoverCandidate || !lease) return
  if (!engine.running || !reportsHistoryTail(state, engine.nodeId)) return
  const attempt = attemptKey(engine, state, lease)
  if (attempts.get(engine) === attempt) return reportUnsettledTakeover(engine, state)
  const pages = pageGroups.get(engine)
  const point = pages?.active() ? pages.history.current : undefined
  if (pages?.active()) {
    if (!point || !state.durabilityCommitId) return
  } else if (!servesItsData(engine.syncState.phase) || !(await engine.log.isSyncCompleted())) return
  attempts.set(engine, attempt)
  const tail = point ? undefined : await selectHistoryTail(engine)
  const position = point && (await reportedPosition(engine, point))
  const recorded = currentHistoryTail(state, engine.nodeId)
  const target = { clusterId: config.clusterId, groupId: config.groupId, nodeId: engine.nodeId, sessionLeaseId: lease }
  if (
    recorded?.sessionLeaseId !== lease ||
    recorded.hlc !== tail?.hlc ||
    recorded.txId !== tail?.txId ||
    !samePosition(recorded.pagePosition, comparedPosition(position, state.featureLevel))
  ) {
    const updated = await coordinator.recordHistoryTail({
      ...target,
      ...(tail ? { historyTail: tail } : {}),
      ...(position ? { pagePosition: position } : {}),
    })
    if (updated && engine.running) applyCoordinatorState(engine, updated)
    return
  }
  const proof = await takeoverProof(engine, state)
  if (!proof && pages?.active()) noteUnsettledTakeover(engine, state)
  if (state.drainingNodeIds.includes(engine.nodeId)) return
  if (!proof || !engine.running) return
  if (engine.coordinatorState !== state) {
    attempts.delete(engine)
    return
  }
  const admitted = await coordinator.admitTakeoverCandidate({ ...target, ...proof, expectedVersion: state.version })
  if (admitted && engine.running) applyCoordinatorState(engine, admitted)
}

/**
 * Acts for a replica outside the in-sync set. While its group has no in-sync voter and no primary that can serve, the
 * replica records its newest history transaction, and it asks the coordinator to admit it once its change log holds
 * the recorded transactions of enough other voters, so that the controller can promote it. Otherwise it reports its
 * applied position to the current primary.
 *
 * @param engine - The replica's engine.
 * @returns A promise that settles once the replica has made its one coordinator call or sent its report.
 *
 * @internal
 */
export async function reportFromOutsideInSyncSet(engine: ReplicationEngine): Promise<void> {
  const state = engine.coordinatorState
  if (!state || !awaitsTakeover(state)) return reportPositionForAdmission(engine)
  try {
    await pursueTakeover(engine, state)
  } catch (error) {
    attempts.delete(engine)
    throw error
  }
}
