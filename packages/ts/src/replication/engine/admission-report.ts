import { IN_SYNC_ACKNOWLEDGEMENT_FEATURE_LEVEL, isGroupMember } from '../coordinator/group-rules.js'
import type { ReplicationEngine } from './engine.js'
import { isAnchoredToCurrentTerm } from './history-anchor.js'
import { servesItsData } from './internal-types.js'
import { positionReport } from './position-report.js'

/**
 * Sends the current primary this replica's applied position while the replica stays outside the in-sync set, so that
 * the primary, which admits replicas from their acknowledgements from feature level 2, can admit a caught-up replica
 * that receives no new writes, and so that a restarted primary can prove its copy against the replica's. A repairing
 * or faulted replica sends nothing, because it rejoins through a separate path.
 *
 * A replica that has not reconciled its history with the current term sets `historyTerm` on its report to the term whose
 * history it holds. It sends that report only to a primary whose handshake sets `historyTermReports`, because any other
 * primary can count the report towards an admission.
 *
 * @param engine - The replica's engine.
 * @returns A promise that settles once the report is sent, or at once when the replica has nothing to report.
 *
 * @internal
 */
export async function reportPositionForAdmission(engine: ReplicationEngine): Promise<void> {
  const state = engine.coordinatorState
  if (!engine.running || !state || state.featureLevel < IN_SYNC_ACKNOWLEDGEMENT_FEATURE_LEVEL) return
  const nodeId = engine.nodeId
  const primaryId = state.currentPrimary?.nodeId
  if (!primaryId || primaryId === nodeId || state.inSyncNodeIds.includes(nodeId)) return
  if (!isGroupMember(state, nodeId)) return
  if (state.repairingNodeIds.includes(nodeId) || state.faultedNodeIds.includes(nodeId)) return
  if (!servesItsData(engine.syncState.phase)) return
  const primary = engine.config.transport.peers().get(primaryId)
  if (!primary) return
  const historyTerm = isAnchoredToCurrentTerm(engine) ? undefined : engine.history.anchoredTerm
  if (historyTerm === null || (historyTerm !== undefined && primary.historyTermReports !== true)) return
  const appliedSeq = await engine.log.getLastAppliedSeq(primaryId)
  if (
    !engine.running ||
    engine.coordinatorState !== state ||
    (engine.host && engine.config.transport.peers().get(primaryId) !== primary)
  )
    return
  const report = positionReport(engine, appliedSeq)
  await engine.config.transport.sendAck(primaryId, historyTerm === undefined ? report : { ...report, historyTerm })
}
