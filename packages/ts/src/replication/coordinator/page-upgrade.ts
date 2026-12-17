import {
  arraysEqual,
  groupMemberIds,
  majorityOf,
  PAGE_FEATURE_LEVEL,
  SHARED_NODE_FEATURE_LEVEL,
} from './group-rules.js'
import type { CoordinatorNodeSession, RaiseFeatureLevelInput, ReplicationGroupState } from './types.js'

export const pageVote = Symbol.for('sirannon.replication.page-vote')

type Vote = {
  id: string
  nodeId: string
  lease: string
  sequence: bigint | null
}

type Upgrade = NonNullable<ReplicationGroupState['pageUpgrade']>
type Session = (node: string) => CoordinatorNodeSession | null

/**
 * Checks that the same primary and members hold the leases that authorised the snapshot.
 * @param state - The latest group record.
 * @param pending - The snapshot that the group is preparing.
 * @param session - The current session of each member.
 * @returns True while every member can complete the upgrade under the recorded leases.
 * @internal
 */
export function matchesPageUpgrade(state: ReplicationGroupState, pending: Upgrade, session: Session): boolean {
  const members = groupMemberIds(state)
  return (
    pending.primary === state.currentPrimary?.nodeId &&
    pending.term === String(state.primaryTerm) &&
    arraysEqual(pending.inSync, state.inSyncNodeIds) &&
    arraysEqual(pending.voters, state.votingDataBearingNodeIds) &&
    members.length === Object.keys(pending.leases).length &&
    members.every(id => pending.leases[id] && pending.leases[id] === session(id)?.lease.id) &&
    pending.inSync.every(id => pending.leases[id] === state.inSyncSessionLeases?.[id]) &&
    !state.faultedNodeIds.some(id => pending.inSync.includes(id)) &&
    !state.repairingNodeIds.some(id => pending.inSync.includes(id))
  )
}

/**
 * Records the pending upgrade and each member's proof under the leases that the coordinator checked.
 * @param state - The current record.
 * @param input - The operator's request or a member's vote.
 * @param session - The live session of a group member.
 * @param updatedAtMs - The coordinator's current time.
 * @returns The record to store in the same transaction as the lease checks.
 * @internal
 */
export function pageUpgradeState(
  state: ReplicationGroupState,
  input: RaiseFeatureLevelInput & { [pageVote]?: Vote },
  session: Session,
  updatedAtMs: number,
): ReplicationGroupState {
  const { pageUpgrade, ...rest } = state
  const vote = input[pageVote]
  if (vote && vote.id !== pageUpgrade?.id) return state
  if (!pageUpgrade) {
    const primary = state.currentPrimary?.nodeId
    const inSync = state.inSyncNodeIds
    const voters = state.votingDataBearingNodeIds
    if (
      state.featureLevel < SHARED_NODE_FEATURE_LEVEL ||
      !primary ||
      !inSync.includes(primary) ||
      inSync.filter(id => voters.includes(id)).length < majorityOf(voters.length)
    )
      throw new RangeError('Page replication requires a hosted primary and an in-sync majority')
    const pending: Upgrade = {
      id: crypto.randomUUID().replaceAll('-', ''),
      term: String(state.primaryTerm),
      primary,
      voters: [...voters],
      inSync: [...inSync],
      leases: Object.fromEntries(groupMemberIds(state).map(id => [id, session(id)?.lease.id ?? ''])),
      saved: [],
    }
    if (!matchesPageUpgrade(state, pending, session)) throw new RangeError('The in-sync sessions have changed')
    return { ...rest, pageUpgrade: pending, updatedAtMs }
  }
  if (!matchesPageUpgrade(state, pageUpgrade, session)) return { ...rest, updatedAtMs }
  if (!vote || !pageUpgrade.inSync.includes(vote.nodeId) || pageUpgrade.leases[vote.nodeId] !== vote.lease) return state
  const { sequence, nodeId } = vote
  if (
    sequence === null ||
    sequence < state.durabilityPointSeq ||
    (pageUpgrade.sequence !== undefined && String(sequence) !== pageUpgrade.sequence)
  )
    return { ...rest, updatedAtMs }
  if (pageUpgrade.saved.includes(nodeId)) return state
  if (!pageUpgrade.saved.length && nodeId !== pageUpgrade.primary) return state
  const saved = [...pageUpgrade.saved, nodeId]
  if (!pageUpgrade.inSync.every(id => saved.includes(id)))
    return { ...rest, updatedAtMs, pageUpgrade: { ...pageUpgrade, saved, sequence: String(sequence) } }
  return {
    ...rest,
    updatedAtMs,
    featureLevel: PAGE_FEATURE_LEVEL,
    pageSnapshotId: pageUpgrade.id,
    durabilityCommitId: pageUpgrade.id,
    durabilityPointSeq: sequence,
    inSyncMajorityTerm: state.primaryTerm,
  }
}
