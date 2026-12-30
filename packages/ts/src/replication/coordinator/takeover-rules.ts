import { COMMIT_TERM_FEATURE_LEVEL, majorityOf, PAGE_FEATURE_LEVEL, SHARED_NODE_FEATURE_LEVEL } from './group-rules.js'
import type { AdmitTakeoverCandidateInput, RecordedHistoryTail, RecordHistoryTailInput } from './takeover-inputs.js'
import type { ReplicationGroupState } from './types.js'

/**
 * Returns true while a group has no in-sync voter and either names no primary or names a repairing or faulted one,
 * which leaves the controller no voter to promote until a voter proves that it holds every acknowledged write.
 *
 * From the shared-node feature level, an in-sync voter counts only while it holds the session lease that the group
 * recorded at its admission, as a node's view of the group counts it.
 *
 * @param state - The group state to check.
 * @param liveLease - Returns the session lease that a node holds, or undefined when it holds none. Omit it for a state
 * whose in-sync set a node's view has already filtered.
 * @returns False for a retired group and for a group with an in-sync voter or a primary that can serve.
 *
 * @internal
 */
export function awaitsTakeover(
  state: ReplicationGroupState,
  liveLease?: (nodeId: string) => string | undefined,
): boolean {
  if (state.retiredToClusterId !== undefined) return false
  const primary = state.currentPrimary?.nodeId
  if (primary !== undefined && !state.repairingNodeIds.includes(primary) && !state.faultedNodeIds.includes(primary))
    return false
  return !state.inSyncNodeIds.some(
    nodeId =>
      state.votingDataBearingNodeIds.includes(nodeId) &&
      (!liveLease ||
        state.featureLevel < SHARED_NODE_FEATURE_LEVEL ||
        (state.inSyncSessionLeases?.[nodeId] !== undefined && state.inSyncSessionLeases[nodeId] === liveLease(nodeId))),
  )
}

/**
 * Returns true when a node is a voter that is neither repairing nor faulted, so that its recorded history transaction
 * counts towards another voter's proof.
 *
 * @param state - The group state to check.
 * @param nodeId - The node to check.
 * @returns False for a pending voter and for a node outside the group.
 *
 * @internal
 */
export function reportsHistoryTail(state: ReplicationGroupState, nodeId: string): boolean {
  return (
    state.votingDataBearingNodeIds.includes(nodeId) &&
    !state.repairingNodeIds.includes(nodeId) &&
    !state.faultedNodeIds.includes(nodeId)
  )
}

/**
 * Returns the other voters whose recorded history transactions count towards one candidate's proof, and how many of
 * them the candidate's change log must hold: `n - m + 1` of them, or all of them when fewer remain. A candidate that
 * lacks the group's durability commit needs at least `n - m` of them, however few remain, because the candidate and
 * that many other voters make up `n - m + 1` voters, and every majority includes one of those.
 *
 * @param state - The group state to read.
 * @param candidate - The voter that would join the in-sync set.
 * @param holdsDurabilityCommit - False when the candidate's history lacks the durability commit of a page group.
 * @returns The voters that count and the number that the proof requires.
 *
 * @internal
 */
export function takeoverWitnesses(
  state: ReplicationGroupState,
  candidate: string,
  holdsDurabilityCommit = true,
): { witnesses: string[]; required: number } {
  const witnesses = state.votingDataBearingNodeIds.filter(
    nodeId => nodeId !== candidate && reportsHistoryTail(state, nodeId),
  )
  const voters = state.votingDataBearingNodeIds.length
  const outsideMajority = voters - majorityOf(voters)
  const required = Math.min(outsideMajority + 1, witnesses.length)
  return { witnesses, required: holdsDurabilityCommit ? required : Math.max(required, outsideMajority) }
}

/**
 * Returns the history transaction that a voter recorded in the group's current term.
 *
 * @param state - The group state to read.
 * @param nodeId - The voter whose record to read.
 * @returns The record, or undefined when the voter recorded none in the current term.
 *
 * @internal
 */
export function currentHistoryTail(state: ReplicationGroupState, nodeId: string): RecordedHistoryTail | undefined {
  const tail = state.historyTails?.[nodeId]
  return tail && tail.primaryTerm === state.primaryTerm ? tail : undefined
}

type ReportedPosition = NonNullable<RecordedHistoryTail['pagePosition']>

function isInt64(value: string): boolean {
  return /^(0|[1-9][0-9]{0,18})$/.test(value) && BigInt(value) <= 9223372036854775807n
}

function isPagePosition(position: ReportedPosition | undefined): position is ReportedPosition {
  if (!position || !/^[0-9a-f]{32}$/.test(position.commitId) || !isInt64(position.sequence)) return false
  const { commitTerm, commitStoreId } = position
  if (commitTerm === undefined && commitStoreId === undefined) return true
  return commitTerm !== undefined && isInt64(commitTerm) && !!commitStoreId && commitStoreId.length <= 256
}

/**
 * Returns the page position that the group's feature level compares, which leaves out the commit term below level 7.
 *
 * @param position - The position that a voter reports or that the coordinator records.
 * @param featureLevel - The group's feature level.
 * @returns The compared fields, or undefined when there is no position.
 *
 * @internal
 */
export function comparedPosition(
  position: ReportedPosition | undefined,
  featureLevel: number,
): ReportedPosition | undefined {
  if (!position || featureLevel >= COMMIT_TERM_FEATURE_LEVEL) return position
  return { commitId: position.commitId, sequence: position.sequence }
}

/**
 * Returns whether two page positions hold the same commit, sequence, and recorded term.
 *
 * @param a - The first position.
 * @param b - The second position.
 * @returns True when every field is the same, or when both positions are absent.
 *
 * @internal
 */
export function samePosition(a: ReportedPosition | undefined, b: ReportedPosition | undefined): boolean {
  return (
    a?.commitId === b?.commitId &&
    a?.sequence === b?.sequence &&
    a?.commitTerm === b?.commitTerm &&
    a?.commitStoreId === b?.commitStoreId
  )
}

/**
 * Returns the group state after one voter records its newest history transaction, while the group awaits a takeover.
 *
 * @param state - The group state that the coordinator holds.
 * @param input - The voter's report.
 * @param liveLease - Returns the session lease that a node holds, or undefined when it holds none.
 * @param nowMs - The time of the change.
 * @returns `state` itself when the group does not await a takeover, when the node may not report, when the lease is not
 * the node's live lease, or when the record already holds the report.
 *
 * @internal
 */
export function nextHistoryTailState(
  state: ReplicationGroupState,
  input: RecordHistoryTailInput,
  liveLease: (nodeId: string) => string | undefined,
  nowMs: number,
): ReplicationGroupState {
  if (!awaitsTakeover(state, liveLease) || !reportsHistoryTail(state, input.nodeId)) return state
  if (liveLease(input.nodeId) !== input.sessionLeaseId) return state
  if (state.featureLevel >= PAGE_FEATURE_LEVEL) {
    if (input.historyTail || !isPagePosition(input.pagePosition)) return state
  } else if (input.pagePosition) return state
  const position = comparedPosition(input.pagePosition, state.featureLevel)
  const current = currentHistoryTail(state, input.nodeId)
  if (
    current?.sessionLeaseId === input.sessionLeaseId &&
    samePosition(current.pagePosition, position) &&
    current.hlc === input.historyTail?.hlc &&
    current.txId === input.historyTail?.txId
  )
    return state
  const recorded: RecordedHistoryTail = {
    sessionLeaseId: input.sessionLeaseId,
    primaryTerm: state.primaryTerm,
    ...(position ? { pagePosition: position } : {}),
    ...(input.historyTail ? { hlc: input.historyTail.hlc, txId: input.historyTail.txId } : {}),
  }
  return { ...state, historyTails: { ...state.historyTails, [input.nodeId]: recorded }, updatedAtMs: nowMs }
}

/**
 * Returns the witnesses that count towards a candidate's proof: the ones that it names, that may report, and that
 * still hold the session lease under which they recorded their history transaction in the current term.
 *
 * @param state - The group state that the coordinator holds.
 * @param input - The candidate's request.
 * @param liveLease - Returns the session lease that a node holds, or undefined when it holds none.
 * @returns The counted witnesses, each once.
 *
 * @internal
 */
export function countedTakeoverWitnesses(
  state: ReplicationGroupState,
  input: AdmitTakeoverCandidateInput,
  liveLease: (nodeId: string) => string | undefined,
): string[] {
  const { witnesses } = takeoverWitnesses(state, input.nodeId)
  return [...new Set(input.confirmedNodeIds)].filter(nodeId => {
    const tail = currentHistoryTail(state, nodeId)
    return (
      witnesses.includes(nodeId) &&
      tail !== undefined &&
      liveLease(nodeId) === tail.sessionLeaseId &&
      (state.featureLevel < PAGE_FEATURE_LEVEL || !!tail.pagePosition)
    )
  })
}

/**
 * Returns the group state after the coordinator admits a takeover candidate to the in-sync set, which records the
 * candidate's session lease and clears every recorded history transaction.
 *
 * @param state - The group state that the coordinator holds.
 * @param input - The candidate's request.
 * @param liveLease - Returns the session lease that a node holds, or undefined when it holds none.
 * @param nowMs - The time of the change.
 * @returns `state` itself when the group changed since the candidate read it, no longer awaits a takeover, or when the
 * candidate may not join or counts too few witnesses.
 *
 * @internal
 */
export function nextTakeoverAdmissionState(
  state: ReplicationGroupState,
  input: AdmitTakeoverCandidateInput,
  liveLease: (nodeId: string) => string | undefined,
  nowMs: number,
): ReplicationGroupState {
  if (state.version !== input.expectedVersion || !awaitsTakeover(state, liveLease)) return state
  if (!reportsHistoryTail(state, input.nodeId) || state.drainingNodeIds.includes(input.nodeId)) return state
  const comparesTerms = state.featureLevel >= COMMIT_TERM_FEATURE_LEVEL
  if (state.featureLevel >= PAGE_FEATURE_LEVEL) {
    const tail = currentHistoryTail(state, input.nodeId)
    if (!tail?.pagePosition || tail.sessionLeaseId !== input.sessionLeaseId) return state
    const belowDurabilityPoint = BigInt(tail.pagePosition.sequence) < state.durabilityPointSeq
    if (!comparesTerms && (belowDurabilityPoint || input.holdsDurabilityCommit === false)) return state
  }
  if (liveLease(input.nodeId) !== input.sessionLeaseId) return state
  const holdsCommit = !comparesTerms || input.holdsDurabilityCommit === true
  const { required } = takeoverWitnesses(state, input.nodeId, holdsCommit)
  if (countedTakeoverWitnesses(state, input, liveLease).length < required) return state
  const { historyTails: _cleared, ...rest } = state
  return {
    ...rest,
    inSyncNodeIds: [input.nodeId],
    ...(state.featureLevel >= SHARED_NODE_FEATURE_LEVEL
      ? { inSyncSessionLeases: { ...state.inSyncSessionLeases, [input.nodeId]: input.sessionLeaseId } }
      : {}),
    updatedAtMs: nowMs,
  }
}
