import { selectMaxAssignedChangeSeq, selectPrimaryTermStart } from '../../core/system-catalog/index.js'
import { isGroupMember } from '../coordinator/group-rules.js'
import { replicatesPages } from '../coordinator/page-record.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { CoordinatorError, TopologyError } from '../errors.js'
import { holdsDurablePageCommit, holdsPageCopy } from '../pages/held-copy.js'
import { pageGroups } from '../pages/registry.js'
import { applyCoordinatorState, canWriteRowVersions, errorDetails } from './coordinator-authority.js'
import type { ReplicationEngine } from './engine.js'
import { acceptsGroupState, assertSupportedFeatureLevel } from './group-state-version.js'
import { updateInSyncSetFromCurrent } from './in-sync-updates.js'
import { noteReturnToReads } from './majority-reads.js'
import { holdsPrimaryAuthorityFor } from './primary-duty.js'

/**
 * Returns true when the group state that this node last read counts the node among the group's voters or pending
 * voters.
 *
 * @param engine - The node's engine.
 * @returns False before the node reads a group state, and for a node outside the group.
 *
 * @internal
 */
export function isLocalNodeMember(engine: ReplicationEngine): boolean {
  const state = engine.coordinatorState
  return state !== null && isGroupMember(state, engine.nodeId)
}

/**
 * Returns true when the group state that this node last read shows that an operator removed the node from the group,
 * so that the node refuses to serve reads and writes.
 *
 * @param engine - The node's engine.
 * @returns False before the node reads a group state, and for a member.
 *
 * @internal
 */
export function isLocalNodeRemoved(engine: ReplicationEngine): boolean {
  return engine.coordinatorState !== null && !isLocalNodeMember(engine)
}

/**
 * Records a group state on the engine without passing it to the demotion handler, for a state that this node wrote
 * itself, unless the engine holds a state with a higher version.
 *
 * @param engine - The node's engine.
 * @param state - The group state that the coordinator returned.
 *
 * @internal
 */
export function keepCoordinatorState(engine: ReplicationEngine, state: ReplicationGroupState): void {
  const wroteVersions = canWriteRowVersions(engine)
  if (!acceptsGroupState(engine, state)) return
  const previous = engine.coordinatorState
  engine.coordinatorState = state
  engine.coordinatorAuthority = holdsPrimaryAuthorityFor(engine, state)
  if (!wroteVersions && canWriteRowVersions(engine)) engine.database.noteRowVersionsAllowed()
  noteReturnToReads(engine, previous)
}

/**
 * Returns the group state after this replica leaves the in-sync set. The current primary never leaves it this way.
 *
 * @param engine - The replica's engine.
 * @param state - A group state that the replica read, or undefined to read the group first.
 * @param purpose - What the update records, as a phrase that completes 'while this node recorded'.
 * @param beforeRegistration - Whether the replica must reread the group before it has a session if another voter leaves concurrently.
 * @returns The group state after the update.
 * @throws CoordinatorError when the coordinator holds no state for the group, or when the set changes on every
 * attempt.
 *
 * @internal
 */
export async function removeLocalNodeFromInSyncSet(
  engine: ReplicationEngine,
  state: ReplicationGroupState | undefined,
  purpose: string,
  beforeRegistration = false,
): Promise<ReplicationGroupState> {
  const next = await updateInSyncSetFromCurrent(engine, {
    purpose,
    known: state,
    beforeRegistration,
    change: current =>
      current.inSyncNodeIds.includes(engine.nodeId) && current.currentPrimary?.nodeId !== engine.nodeId
        ? { inSyncNodeIds: current.inSyncNodeIds.filter(nodeId => nodeId !== engine.nodeId) }
        : null,
  })
  applyCoordinatorState(engine, next)
  return next
}

/**
 * Returns the group state after this node marks itself repairing, which also takes it out of the in-sync set, so that
 * it rebuilds through a full copy before it counts towards the majority again.
 *
 * @param engine - The node's engine.
 * @param state - The group state that the node read.
 * @returns The group state after the update, or `state` when it already shows the node repairing or faulted.
 * @throws CoordinatorError when the coordinator holds no state for the group.
 *
 * @internal
 */
export async function markLocalNodeRepairing(
  engine: ReplicationEngine,
  state: ReplicationGroupState,
): Promise<ReplicationGroupState> {
  if (state.repairingNodeIds.includes(engine.nodeId) || state.faultedNodeIds.includes(engine.nodeId)) return state
  const updated = await writeLocalRepairing(engine, state)
  if (updated) keepCoordinatorState(engine, updated)
  return updated ?? state
}

async function writeLocalRepairing(
  engine: ReplicationEngine,
  known: ReplicationGroupState,
): Promise<ReplicationGroupState | null> {
  const config = engine.config.coordinator
  if (!config) return null
  const updated = await config.coordinator.updateNodeMaintenance({
    clusterId: config.clusterId,
    groupId: config.groupId,
    nodeId: engine.nodeId,
    repairing: true,
  })
  if (!updated) {
    throw new CoordinatorError(
      'The coordinator holds no state for this replication group, so this node cannot mark itself for repair',
      errorDetails(engine, known),
    )
  }
  return updated
}

async function holdsCompleteCopy(engine: ReplicationEngine, state: ReplicationGroupState): Promise<boolean> {
  if (!replicatesPages(state)) return engine.log.isSyncCompleted()
  return pageGroups.has(engine) && (await holdsPageCopy(engine, state))
}

async function fileReachesDurabilityPoint(engine: ReplicationEngine, state: ReplicationGroupState): Promise<boolean> {
  if (replicatesPages(state)) return pageGroups.has(engine) && (await holdsDurablePageCommit(engine, state))
  const termStart = await selectPrimaryTermStart(engine.writerConn)
  if (termStart === null || termStart.term !== state.primaryTerm) return false
  return (await selectMaxAssignedChangeSeq(engine.writerConn)) >= state.durabilityPointSeq
}

/**
 * Returns the group state after a restarted node applies the rules that make it prove its copy again. The primary
 * keeps its duty only while its file records the start of the current term and holds the group's durability point,
 * and marks itself repairing otherwise. A replica without a complete copy marks itself repairing, and every other
 * replica leaves the in-sync set until it proves that it holds every acknowledged write. From feature level 6, the
 * primary keeps its duty only while its file holds the page commit at the durability point, and a replica's copy is
 * complete while its file holds the group's page snapshot or the upgrade snapshot that it saved.
 *
 * @param engine - The restarted node's engine.
 * @param state - The group state that the node read at startup.
 * @returns The group state after the rules, or `state` for a node outside the group and for a node that the rules
 * leave as it is.
 * @throws CoordinatorError when the coordinator holds no state for the group.
 *
 * @internal
 */
export async function applyCoordinatorRestartRules(
  engine: ReplicationEngine,
  state: ReplicationGroupState,
): Promise<ReplicationGroupState> {
  assertSupportedFeatureLevel(engine, state)
  const nodeId = engine.nodeId
  if (!isGroupMember(state, nodeId)) return state
  if (state.currentPrimary?.nodeId !== nodeId) {
    const outOfService = state.repairingNodeIds.includes(nodeId) || state.faultedNodeIds.includes(nodeId)
    if (!outOfService && engine.initialSync && !(await holdsCompleteCopy(engine, state))) {
      return markLocalNodeRepairing(engine, state)
    }
    state = await removeLocalNodeFromInSyncSet(
      engine,
      state,
      'its departure from the in-sync set when it restarts',
      !engine.host,
    )
    if (state.currentPrimary?.nodeId !== nodeId) return state
  }
  if (await fileReachesDurabilityPoint(engine, state)) return state
  return markLocalNodeRepairing(engine, state)
}

/**
 * Marks this replica repairing before it asks for a full copy, so that the group never promotes the replica while the
 * copy replaces its rows and admits it again only once the copy has finished in the current term. A copy that rebuilds
 * the replica because the group's repairing flag asked for it writes nothing, because that flag belongs to the operator
 * who set it, and a write here would undo an operator who cleared it. A replica that copies pages writes nothing while
 * the group's state marks it repairing, for the same reason and because it asks for the copy again after each refusal.
 *
 * @param engine - The replica's engine.
 * @returns A promise that settles once the coordinator shows the replica repairing, or at once outside coordinator
 * mode, on the current primary, on a faulted node, and during a rebuild that the group's repairing flag started.
 * @throws TopologyError when the group's state shows that this node is not a member.
 * @throws CoordinatorError when the coordinator holds no state for the group.
 *
 * @internal
 */
export async function markRepairingBeforeCopy(engine: ReplicationEngine): Promise<void> {
  const config = engine.config.coordinator
  const known = engine.coordinatorState
  if (!config || !known || engine.rejoin.rebuildingForRepairFlag) return
  if (known.currentPrimary?.nodeId === engine.nodeId || known.faultedNodeIds.includes(engine.nodeId)) return
  if (!isGroupMember(known, engine.nodeId)) {
    throw new TopologyError(`Node '${engine.nodeId}' is not a member of replication group '${config.groupId}'`)
  }
  if (replicatesPages(known) && known.repairingNodeIds.includes(engine.nodeId)) return
  const updated = await writeLocalRepairing(engine, known)
  if (updated) applyCoordinatorState(engine, updated)
}
