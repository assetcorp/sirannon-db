import { compatibilityAllowsPromotion } from './compatibility.js'
import type {
  AdmitNodeToInSyncSetInput,
  CoordinatorCompatibilityMetadata,
  CoordinatorNodeSession,
  ReplicationGroupState,
  SetReplicationGroupStateInput,
  UpdateInSyncSetInput,
  UpdateNodeMaintenanceInput,
} from './types.js'

export const MIN_AUTOMATIC_FAILOVER_VOTERS = 3
export const MAX_GROUP_VOTERS = 7
export const FIRST_FEATURE_LEVEL = 1
export const IN_SYNC_ACKNOWLEDGEMENT_FEATURE_LEVEL = 2
export const REPLICATED_SCHEMA_OBJECTS_FEATURE_LEVEL = 3
const UNSTORED_GROUP_STATE_STAMP = { version: 0n, storeId: '' }

/**
 * Returns how many voters make up a majority of a group's voters.
 *
 * @param voterCount - The number of voters in the group.
 * @returns More than half of `voterCount`.
 *
 * @internal
 */
export function majorityOf(voterCount: number): number {
  return Math.floor(voterCount / 2) + 1
}

/**
 * Returns the group state with its in-sync majority term set to the current term when the in-sync set holds a
 * majority of the voters, so that every coordinator write that gives the set a majority also records that fact.
 *
 * @param state - The group state that a coordinator write is about to store.
 * @returns `state` itself when the record already holds, and otherwise a copy that records the current term.
 *
 * @internal
 */
export function recordInSyncMajority(state: ReplicationGroupState): ReplicationGroupState {
  const voters = state.votingDataBearingNodeIds
  const inSyncVoters = state.inSyncNodeIds.filter(nodeId => voters.includes(nodeId)).length
  if (state.inSyncMajorityTerm >= state.primaryTerm || inSyncVoters < majorityOf(voters.length)) return state
  return { ...state, inSyncMajorityTerm: state.primaryTerm }
}

/**
 * Refuses a group whose voters and pending voters number more than seven.
 *
 * @param voterCount - The number of voters and pending voters that the group would hold.
 * @param groupId - The group's ID, for the error message.
 * @throws RangeError when `voterCount` exceeds seven.
 *
 * @internal
 */
export function assertVoterCap(voterCount: number, groupId: string): void {
  if (voterCount > MAX_GROUP_VOTERS) {
    throw new RangeError(
      `Replication group '${groupId}' would hold ${voterCount} voters and pending voters, more than the limit of ${MAX_GROUP_VOTERS}`,
    )
  }
}

/**
 * Refuses a feature level that is not a whole number of at least 1.
 *
 * @param featureLevel - The level to check.
 * @throws RangeError for any other value.
 *
 * @internal
 */
export function assertFeatureLevel(featureLevel: number): void {
  if (!Number.isSafeInteger(featureLevel) || featureLevel < FIRST_FEATURE_LEVEL) {
    throw new RangeError(`featureLevel must be a safe integer of at least ${FIRST_FEATURE_LEVEL}`)
  }
}

export function assertNonEmpty(value: string, name: string): void {
  if (value.length === 0) {
    throw new TypeError(`${name} must not be empty`)
  }
}

export function assertPositiveTtl(ttlMs: number): void {
  if (!Number.isSafeInteger(ttlMs) || ttlMs <= 0) {
    throw new RangeError('ttlMs must be a positive safe integer')
  }
}

export function assertNonNegativeTerm(term: bigint): void {
  if (term < 0n) {
    throw new RangeError('primaryTerm must not be negative')
  }
}

export function assertNonNegativeSeq(seq: bigint, name: string): void {
  if (seq < 0n) {
    throw new RangeError(`${name} must not be negative`)
  }
}

export function assertSubset(values: string[], allowed: string[], name: string): void {
  const allowedSet = new Set(allowed)
  for (const value of values) {
    if (!allowedSet.has(value)) {
      throw new RangeError(`${name} contains node id '${value}' that is not configured for the replication group`)
    }
  }
}

export function assertPrimaryInGroup(primary: { nodeId: string } | null, votingDataBearingNodeIds: string[]): void {
  if (!primary) return
  assertNonEmpty(primary.nodeId, 'primary.nodeId')
  if (!votingDataBearingNodeIds.includes(primary.nodeId)) {
    throw new RangeError(`Primary node '${primary.nodeId}' is not configured for the replication group`)
  }
}

export function assertNoInSyncAdditions(previous: string[], next: string[]): void {
  const previousSet = new Set(previous)
  for (const nodeId of next) {
    if (!previousSet.has(nodeId)) {
      throw new RangeError(`Node '${nodeId}' cannot be added to the in-sync set without catch-up proof`)
    }
  }
}

export function normaliseNodeIds(nodeIds: string[], name: string): string[] {
  const seen = new Set<string>()
  const result: string[] = []
  for (const nodeId of nodeIds) {
    assertNonEmpty(nodeId, `${name} entry`)
    if (seen.has(nodeId)) {
      throw new RangeError(`${name} contains duplicate node id '${nodeId}'`)
    }
    seen.add(nodeId)
    result.push(nodeId)
  }
  return result
}

export function setMembership(values: string[], nodeId: string, enabled: boolean | undefined): string[] {
  if (enabled === undefined) return values
  const next = values.filter(value => value !== nodeId)
  if (enabled) {
    next.push(nodeId)
  }
  return next
}

export function removeNodeId(values: string[], nodeId: string): string[] {
  return values.filter(value => value !== nodeId)
}

export function arraysEqual(left: string[], right: string[]): boolean {
  if (left.length !== right.length) return false
  for (let i = 0; i < left.length; i++) {
    if (left[i] !== right[i]) return false
  }
  return true
}

/**
 * Returns true when two lists of distinct node IDs hold the same node IDs, in any order.
 *
 * @param left - One list of distinct node IDs.
 * @param right - The other list of distinct node IDs.
 * @returns True when both lists hold the same node IDs.
 *
 * @internal
 */
export function sameNodeIdSet(left: readonly string[], right: readonly string[]): boolean {
  return left.length === right.length && left.every(nodeId => right.includes(nodeId))
}

export function removeDisplacedPrimaryFromInSyncSet(
  state: ReplicationGroupState,
  displacedPrimaryId: string | undefined,
  nextPrimaryId: string,
): void {
  if (!displacedPrimaryId || displacedPrimaryId === nextPrimaryId) return
  state.inSyncNodeIds = removeNodeId(state.inSyncNodeIds, displacedPrimaryId)
}

export function cloneCompatibility(
  compatibility: CoordinatorCompatibilityMetadata | undefined,
): CoordinatorCompatibilityMetadata | undefined {
  return compatibility ? { ...compatibility } : undefined
}

export function cloneMetadata(metadata: Record<string, unknown> | undefined): Record<string, unknown> | undefined {
  return metadata ? { ...metadata } : undefined
}

export function isEligiblePromotionSession(
  state: ReplicationGroupState,
  nodeId: string,
  session: CoordinatorNodeSession | null,
): session is CoordinatorNodeSession {
  if (!session) {
    return false
  }
  return (
    session.dataBearing &&
    session.voting &&
    state.inSyncNodeIds.includes(nodeId) &&
    compatibilityAllowsPromotion(state.compatibility, session.compatibility) &&
    !state.drainingNodeIds.includes(nodeId) &&
    !state.repairingNodeIds.includes(nodeId) &&
    !state.faultedNodeIds.includes(nodeId)
  )
}

/**
 * Returns the group state after an in-sync set update. This function,
 * {@link nextAdmittedInSyncState}, and {@link nextMaintenanceState} implement the
 * membership rules that both the etcd and the in-memory coordinators apply, so
 * that both coordinators compute the same in-sync set. This function and
 * {@link nextAdmittedInSyncState} return the state object that the caller
 * passed in when the update changes nothing, which lets the caller skip the
 * write, while {@link nextMaintenanceState} always returns a new object.
 */
export function nextInSyncSetState(
  state: ReplicationGroupState,
  input: UpdateInSyncSetInput,
  nowMs: number,
): ReplicationGroupState {
  if (input.expectedPrimaryTerm !== undefined && state.primaryTerm !== input.expectedPrimaryTerm) return state
  if (input.expectedPrimaryNodeId !== undefined && state.currentPrimary?.nodeId !== input.expectedPrimaryNodeId) {
    return state
  }
  const inSyncNodeIds = normaliseNodeIds(input.inSyncNodeIds, 'inSyncNodeIds')
  assertSubset(inSyncNodeIds, state.votingDataBearingNodeIds, 'inSyncNodeIds')
  assertNoInSyncAdditions(state.inSyncNodeIds, inSyncNodeIds)
  const durabilityPointSeq =
    input.durabilityPointSeq !== undefined && input.durabilityPointSeq > state.durabilityPointSeq
      ? input.durabilityPointSeq
      : state.durabilityPointSeq
  const primaryRemoval = input.expectedPrimaryNodeId !== undefined && inSyncNodeIds.length < state.inSyncNodeIds.length
  if (primaryRemoval && inSyncNodeIds.length < majorityOf(state.votingDataBearingNodeIds.length)) {
    if (durabilityPointSeq === state.durabilityPointSeq) return state
    return { ...state, durabilityPointSeq, updatedAtMs: nowMs }
  }
  if (arraysEqual(inSyncNodeIds, state.inSyncNodeIds) && durabilityPointSeq === state.durabilityPointSeq) {
    return state
  }
  return { ...state, durabilityPointSeq, inSyncNodeIds, updatedAtMs: nowMs }
}

export function nextAdmittedInSyncState(
  state: ReplicationGroupState,
  input: AdmitNodeToInSyncSetInput,
  nowMs: number,
): ReplicationGroupState {
  assertNodeInGroup(state, input.nodeId)
  const pendingVoter = state.pendingVoterNodeIds.includes(input.nodeId)
  const repairing = state.repairingNodeIds.includes(input.nodeId)
  const pendingVoterNeedsCopy = pendingVoter && state.featureLevel < IN_SYNC_ACKNOWLEDGEMENT_FEATURE_LEVEL
  if (
    state.currentPrimary?.nodeId !== input.sourceNodeId ||
    (input.expectedPrimaryTerm !== undefined && state.primaryTerm !== input.expectedPrimaryTerm) ||
    state.drainingNodeIds.includes(input.nodeId) ||
    state.faultedNodeIds.includes(input.nodeId) ||
    ((pendingVoterNeedsCopy || repairing) && input.rejoinSyncCompleted !== true) ||
    input.appliedSeq < state.durabilityPointSeq
  ) {
    return state
  }
  if (input.clearRepairingOnly === true) {
    if (!repairing) return state
    return { ...state, repairingNodeIds: removeNodeId(state.repairingNodeIds, input.nodeId), updatedAtMs: nowMs }
  }
  const inSyncNodeIds = state.inSyncNodeIds.includes(input.nodeId)
    ? state.inSyncNodeIds
    : [...state.inSyncNodeIds, input.nodeId]
  const repairingNodeIds = removeNodeId(state.repairingNodeIds, input.nodeId)
  if (pendingVoter) {
    return {
      ...state,
      votingDataBearingNodeIds: [...state.votingDataBearingNodeIds, input.nodeId],
      pendingVoterNodeIds: removeNodeId(state.pendingVoterNodeIds, input.nodeId),
      inSyncNodeIds,
      repairingNodeIds,
      updatedAtMs: nowMs,
    }
  }
  if (arraysEqual(inSyncNodeIds, state.inSyncNodeIds) && arraysEqual(repairingNodeIds, state.repairingNodeIds)) {
    return state
  }
  return { ...state, inSyncNodeIds, repairingNodeIds, updatedAtMs: nowMs }
}

/**
 * Returns the IDs of a group's members, which are its voters followed by its pending voters.
 *
 * @param state - The group state to read.
 * @returns The voters and the pending voters, in that order.
 */
export function groupMemberIds(state: ReplicationGroupState): string[] {
  return [...state.votingDataBearingNodeIds, ...state.pendingVoterNodeIds]
}

/**
 * Returns true when a node is one of a group's members, which are its voters and its pending voters.
 *
 * @param state - The group state to read.
 * @param nodeId - The node to look for.
 * @returns True for a voter or a pending voter.
 */
export function isGroupMember(state: ReplicationGroupState, nodeId: string): boolean {
  return state.votingDataBearingNodeIds.includes(nodeId) || state.pendingVoterNodeIds.includes(nodeId)
}

export function nextMaintenanceState(
  state: ReplicationGroupState,
  input: UpdateNodeMaintenanceInput,
  nowMs: number,
): ReplicationGroupState {
  assertNodeInGroup(state, input.nodeId)
  const leavingService = input.draining === true || input.repairing === true || input.faulted === true
  return {
    ...state,
    drainingNodeIds: setMembership(state.drainingNodeIds, input.nodeId, input.draining),
    repairingNodeIds: setMembership(state.repairingNodeIds, input.nodeId, input.repairing),
    faultedNodeIds: setMembership(state.faultedNodeIds, input.nodeId, input.faulted),
    inSyncNodeIds: leavingService ? removeNodeId(state.inSyncNodeIds, input.nodeId) : state.inSyncNodeIds,
    updatedAtMs: nowMs,
  }
}

function assertNodeInGroup(state: ReplicationGroupState, nodeId: string): void {
  if (!isGroupMember(state, nodeId)) {
    throw new RangeError(`Node '${nodeId}' is not configured for the replication group`)
  }
}

export function buildReplicationGroupState(
  input: SetReplicationGroupStateInput,
  nowMs: number = Date.now(),
): ReplicationGroupState {
  assertNonEmpty(input.clusterId, 'clusterId')
  assertNonEmpty(input.groupId, 'groupId')
  const votingDataBearingNodeIds = normaliseNodeIds(input.votingDataBearingNodeIds, 'votingDataBearingNodeIds')
  const inSyncNodeIds = normaliseNodeIds(input.inSyncNodeIds ?? [], 'inSyncNodeIds')
  const drainingNodeIds = normaliseNodeIds(input.drainingNodeIds ?? [], 'drainingNodeIds')
  const repairingNodeIds = normaliseNodeIds(input.repairingNodeIds ?? [], 'repairingNodeIds')
  const faultedNodeIds = normaliseNodeIds(input.faultedNodeIds ?? [], 'faultedNodeIds')
  const pendingVoterNodeIds = normaliseNodeIds(input.pendingVoterNodeIds ?? [], 'pendingVoterNodeIds')
  assertNonNegativeTerm(input.primaryTerm ?? 0n)
  assertNonNegativeSeq(input.durabilityPointSeq ?? 0n, 'durabilityPointSeq')
  const featureLevel = input.featureLevel ?? FIRST_FEATURE_LEVEL
  assertFeatureLevel(featureLevel)
  assertVoterCap(votingDataBearingNodeIds.length + pendingVoterNodeIds.length, input.groupId)
  assertPrimaryInGroup(input.currentPrimary ?? null, votingDataBearingNodeIds)
  for (const nodeId of pendingVoterNodeIds) {
    if (votingDataBearingNodeIds.includes(nodeId)) {
      throw new RangeError(`pendingVoterNodeIds contains node id '${nodeId}' that is already a voter`)
    }
  }
  const memberNodeIds = [...votingDataBearingNodeIds, ...pendingVoterNodeIds]
  assertSubset(inSyncNodeIds, votingDataBearingNodeIds, 'inSyncNodeIds')
  assertSubset(drainingNodeIds, memberNodeIds, 'drainingNodeIds')
  assertSubset(repairingNodeIds, memberNodeIds, 'repairingNodeIds')
  assertSubset(faultedNodeIds, memberNodeIds, 'faultedNodeIds')

  return recordInSyncMajority({
    clusterId: input.clusterId,
    groupId: input.groupId,
    votingDataBearingNodeIds,
    currentPrimary: input.currentPrimary ? { ...input.currentPrimary } : null,
    primaryTerm: input.primaryTerm ?? 0n,
    durabilityPointSeq: input.durabilityPointSeq ?? 0n,
    inSyncNodeIds,
    drainingNodeIds,
    repairingNodeIds,
    faultedNodeIds,
    pendingVoterNodeIds,
    compatibility: cloneCompatibility(input.compatibility),
    featureLevel,
    inSyncMajorityTerm: input.inSyncMajorityTerm ?? 0n,
    updatedAtMs: nowMs,
    ...UNSTORED_GROUP_STATE_STAMP,
  })
}

export function cloneReplicationGroupState(state: ReplicationGroupState): ReplicationGroupState {
  return {
    ...state,
    currentPrimary: state.currentPrimary ? { ...state.currentPrimary } : null,
    votingDataBearingNodeIds: [...state.votingDataBearingNodeIds],
    durabilityPointSeq: state.durabilityPointSeq,
    inSyncNodeIds: [...state.inSyncNodeIds],
    drainingNodeIds: [...state.drainingNodeIds],
    repairingNodeIds: [...state.repairingNodeIds],
    faultedNodeIds: [...state.faultedNodeIds],
    pendingVoterNodeIds: [...state.pendingVoterNodeIds],
    compatibility: cloneCompatibility(state.compatibility),
  }
}
