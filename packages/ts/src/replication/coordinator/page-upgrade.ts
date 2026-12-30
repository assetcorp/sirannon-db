import { CoordinatorError } from '../errors.js'
import {
  arraysEqual,
  FIRST_FEATURE_LEVEL,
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
 * Marks the session of a shared node that registers level 5 until it checks the driver of its databases. The
 * coordinator removes the mark when the node registers its final level.
 *
 * @internal
 */
export const UNCHECKED_DRIVER = { uncheckedDriver: true } as const

/**
 * Returns whether a session's node has yet to check the driver of its databases, so that its final feature level can
 * be higher than the one that it registers.
 *
 * @param session - A live session in the group's cluster.
 * @returns True while the session carries the mark {@link UNCHECKED_DRIVER}.
 * @internal
 */
export function hasUncheckedDriver(session: CoordinatorNodeSession): boolean {
  return session.metadata?.uncheckedDriver === true
}

/**
 * Returns the live sessions of the shared nodes that support less than a feature level. A node that lacks page
 * replication can take the controller lease and rewrite a group's record without the page replication fields that an
 * earlier release does not know.
 *
 * @param sessions - Every live session in the group's cluster.
 * @param required - The feature level, which is 6, the first level with page replication, when the caller gives none.
 * @returns The sessions that register a level from 4 up to but excluding `required`.
 * @internal
 */
export function olderHostedSessions(
  sessions: Iterable<CoordinatorNodeSession>,
  required: number = PAGE_FEATURE_LEVEL,
): CoordinatorNodeSession[] {
  return [...sessions].filter(
    ({ featureLevel: level }) => level !== undefined && level >= SHARED_NODE_FEATURE_LEVEL && level < required,
  )
}

/**
 * Returns the first session that {@link olderHostedSessions} finds.
 *
 * @param sessions - Every live session in the group's cluster.
 * @param required - The feature level that every shared node has to support.
 * @returns The session, or undefined when every shared node supports that level.
 * @internal
 */
export function olderHostedSession(
  sessions: Iterable<CoordinatorNodeSession>,
  required: number,
): CoordinatorNodeSession | undefined {
  return olderHostedSessions(sessions, required)[0]
}

/**
 * Reports that the coordinator stored no group at a feature level with page replication, because a shared node that lacks
 * the level holds a live session.
 *
 * @internal
 */
export class OlderSessionError extends CoordinatorError {
  constructor(older: CoordinatorNodeSession, required: number) {
    super(
      (older.featureLevel ?? FIRST_FEATURE_LEVEL) < PAGE_FEATURE_LEVEL
        ? olderHostedSessionReason(older)
        : `Node '${older.nodeId}' supports feature level ${older.featureLevel}, lower than level ${required} of the new group`,
    )
  }
}

/**
 * Returns the reason that a coordinator gives when it refuses page replication because of an earlier release.
 *
 * @param older - The session that {@link olderHostedSession} returned.
 * @returns A message that identifies the node and the level that it registers.
 * @internal
 */
export function olderHostedSessionReason(older: CoordinatorNodeSession): string {
  return `Node '${older.nodeId}' supports feature level ${older.featureLevel}, and while it holds a live session it can take the controller lease and remove page replication from the group`
}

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
 * @param older - A live session from a shared node of an earlier release, which aborts a pending upgrade and refuses a
 * new one.
 * @returns The record to store in the same transaction as the lease checks.
 * @throws RangeError when the upgrade cannot start.
 * @internal
 */
export function pageUpgradeState(
  state: ReplicationGroupState,
  input: RaiseFeatureLevelInput & { [pageVote]?: Vote },
  session: Session,
  updatedAtMs: number,
  older?: CoordinatorNodeSession,
): ReplicationGroupState {
  const { pageUpgrade, ...rest } = state
  const vote = input[pageVote]
  if (vote && vote.id !== pageUpgrade?.id) return state
  if (older && pageUpgrade) return { ...rest, updatedAtMs }
  if (older) throw new RangeError(olderHostedSessionReason(older))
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
  const { historyTails: _cleared, ...raised } = rest
  return {
    ...raised,
    updatedAtMs,
    featureLevel: PAGE_FEATURE_LEVEL,
    pageSnapshotId: pageUpgrade.id,
    durabilityCommitId: pageUpgrade.id,
    durabilityPointSeq: sequence,
    inSyncMajorityTerm: state.primaryTerm,
  }
}
