import { CHANGES_TABLE } from '../../core/internal-tables.js'
import { selectHistoryBase, selectHistoryTransaction } from '../../core/system-catalog/index.js'
import type { RecordedHistoryTail } from '../coordinator/takeover-inputs.js'
import {
  awaitsTakeover,
  currentHistoryTail,
  reportsHistoryTail,
  takeoverWitnesses,
} from '../coordinator/takeover-rules.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { reportPositionForAdmission } from './admission-report.js'
import { applyCoordinatorState } from './coordinator-authority.js'
import type { ReplicationEngine } from './engine.js'
import { selectHistoryTail } from './full-copy-restart.js'
import { servesItsData } from './internal-types.js'

const attemptedVersions = new WeakMap<ReplicationEngine, string>()

function versionKey(state: ReplicationGroupState): string {
  return `${state.storeId}/${state.version.toString()}`
}

async function holdsHistoryTail(engine: ReplicationEngine, tail: RecordedHistoryTail): Promise<boolean> {
  if (tail.txId === undefined) return true
  if ((await selectHistoryTransaction(engine.writerConn, CHANGES_TABLE, tail.txId)) !== null) return true
  return (await selectHistoryBase(engine.writerConn))?.txId === tail.txId
}

async function confirmedWitnesses(engine: ReplicationEngine, state: ReplicationGroupState): Promise<string[] | null> {
  const { witnesses, required } = takeoverWitnesses(state, engine.nodeId)
  const confirmed: string[] = []
  for (const nodeId of witnesses) {
    const tail = currentHistoryTail(state, nodeId)
    if (tail && (await holdsHistoryTail(engine, tail))) confirmed.push(nodeId)
  }
  return confirmed.length >= required ? confirmed : null
}

async function pursueTakeover(engine: ReplicationEngine, state: ReplicationGroupState): Promise<void> {
  const config = engine.config.coordinator
  const coordinator = config?.coordinator
  const lease = engine.host ? engine.host.liveLease : engine.nodeSessionLeaseId
  if (!config || !coordinator?.recordHistoryTail || !coordinator.admitTakeoverCandidate || !lease) return
  if (!engine.running || !servesItsData(engine.syncState.phase) || !reportsHistoryTail(state, engine.nodeId)) return
  if (attemptedVersions.get(engine) === versionKey(state) || !(await engine.log.isSyncCompleted())) return
  attemptedVersions.set(engine, versionKey(state))
  const tail = await selectHistoryTail(engine)
  const recorded = currentHistoryTail(state, engine.nodeId)
  const target = { clusterId: config.clusterId, groupId: config.groupId, nodeId: engine.nodeId, sessionLeaseId: lease }
  if (recorded?.sessionLeaseId !== lease || recorded.hlc !== tail?.hlc || recorded.txId !== tail?.txId) {
    const updated = await coordinator.recordHistoryTail({ ...target, ...(tail ? { historyTail: tail } : {}) })
    if (updated && engine.running) applyCoordinatorState(engine, updated)
    return
  }
  if (state.drainingNodeIds.includes(engine.nodeId)) return
  const confirmed = await confirmedWitnesses(engine, state)
  if (!confirmed || !engine.running || engine.coordinatorState !== state) return
  const admitted = await coordinator.admitTakeoverCandidate({
    ...target,
    confirmedNodeIds: confirmed,
    expectedVersion: state.version,
  })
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
    attemptedVersions.delete(engine)
    throw error
  }
}
