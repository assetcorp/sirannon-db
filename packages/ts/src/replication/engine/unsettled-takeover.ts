import { COMMIT_VERSION_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import { currentHistoryTail, reportsHistoryTail } from '../coordinator/takeover-rules.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { NoSafePrimaryError } from '../errors.js'
import type { ReplicationEngine } from './engine.js'
import { reportEngineError } from './report-error.js'

const TAKEOVER_SETTLE_MS = 5_000

interface UnsettledTakeover {
  state: ReplicationGroupState
  sinceMs: number
  reported: boolean
}

const unsettled = new WeakMap<ReplicationEngine, UnsettledTakeover>()

function unsettledIn(engine: ReplicationEngine, state: ReplicationGroupState): UnsettledTakeover | undefined {
  const noted = unsettled.get(engine)
  return noted?.state.version === state.version && noted.state.storeId === state.storeId ? noted : undefined
}

function reportOnce(
  engine: ReplicationEngine,
  state: ReplicationGroupState,
  voters: string[],
  hasReport: (nodeId: string, sessionLeaseId: string) => boolean,
): void {
  const noted = unsettledIn(engine, state)
  if (!noted || noted.reported) return
  const sessions = engine.host?.records?.sessions
  if (!sessions || Date.now() - noted.sinceMs < TAKEOVER_SETTLE_MS) return
  for (const nodeId of voters) {
    const lease = sessions.get(nodeId)?.lease.id
    if (!lease || !hasReport(nodeId, lease)) return
  }
  noted.reported = true
  reportEngineError(
    engine,
    new NoSafePrimaryError(
      `Replication group '${state.groupId}' has no primary, because this voter cannot prove that it holds every confirmed write and no other voter asks to lead`,
      { groupId: state.groupId, primaryTerm: state.primaryTerm, reportingNodeIds: voters },
    ),
    'takeover',
    true,
  )
}

/**
 * Notes that this voter counts too few of the reports in one version of the group's state to ask for its admission.
 *
 * @param engine - The voter's engine.
 * @param state - The group state that the voter checked.
 * @internal
 */
export function noteUnsettledTakeover(engine: ReplicationEngine, state: ReplicationGroupState): void {
  if (!unsettledIn(engine, state)) unsettled.set(engine, { state, sinceMs: Date.now(), reported: false })
}

/**
 * Reports `NO_SAFE_PRIMARY` once for a version of the group's state in which the voters cannot settle on a primary.
 *
 * Every voter that may report must hold a live session and a report under it. A voter that counts enough reports
 * changes the state when the coordinator admits it, so a version that is the same five seconds after this voter's check
 * shows that no voter counts enough of them.
 *
 * @param engine - The voter's engine.
 * @param state - The group state that the voter holds.
 * @internal
 */
export function reportUnsettledTakeover(engine: ReplicationEngine, state: ReplicationGroupState): void {
  reportOnce(
    engine,
    state,
    state.votingDataBearingNodeIds.filter(nodeId => reportsHistoryTail(state, nodeId)),
    (nodeId, sessionLeaseId) => currentHistoryTail(state, nodeId)?.sessionLeaseId === sessionLeaseId,
  )
}

/**
 * Reports `NO_SAFE_PRIMARY` once for a version of the group's state in which a restarted primary cannot prove its duty.
 *
 * Every voter that the group does not mark as faulted must hold a live session, and this primary's proof must have a
 * report from each of them except this primary. The function returns at once below the feature level that records
 * versions, and while the coordinator settles the proof.
 *
 * @param engine - The restarted primary's engine.
 * @internal
 */
export function reportUnsettledRestart(engine: ReplicationEngine): void {
  const state = engine.coordinatorState
  const proof = engine.inSync.restartProof
  if (!state || !proof || proof.settling || state.featureLevel < COMMIT_VERSION_FEATURE_LEVEL) return
  noteUnsettledTakeover(engine, state)
  reportOnce(
    engine,
    state,
    state.votingDataBearingNodeIds.filter(nodeId => !state.faultedNodeIds.includes(nodeId)),
    nodeId => nodeId === engine.nodeId || proof.reports.has(nodeId),
  )
}
