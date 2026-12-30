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
 * Every voter that is neither repairing nor faulted must hold a live session and a report under it. A voter that
 * counts enough reports changes the state when the coordinator admits it, so a version that is the same five seconds
 * after this voter's check shows that no voter counts enough of them.
 *
 * @param engine - The voter's engine.
 * @param state - The group state that the voter holds.
 * @internal
 */
export function reportUnsettledTakeover(engine: ReplicationEngine, state: ReplicationGroupState): void {
  const noted = unsettledIn(engine, state)
  if (!noted || noted.reported) return
  const sessions = engine.host?.records?.sessions
  if (!sessions || Date.now() - noted.sinceMs < TAKEOVER_SETTLE_MS) return
  const voters = state.votingDataBearingNodeIds.filter(nodeId => reportsHistoryTail(state, nodeId))
  for (const nodeId of voters) {
    const lease = sessions.get(nodeId)?.lease.id
    if (!lease || currentHistoryTail(state, nodeId)?.sessionLeaseId !== lease) return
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
