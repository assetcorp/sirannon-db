import {
  assertFeatureLevel,
  assertNonEmpty,
  COMMIT_VERSION_FEATURE_LEVEL,
  FIRST_FEATURE_LEVEL,
  groupMemberIds,
  PAGE_FEATURE_LEVEL,
  REPLICATED_SCHEMA_OBJECTS_FEATURE_LEVEL,
} from './group-rules.js'
import { olderHostedSession, pageUpgradeState } from './page-upgrade.js'
import type { CoordinatorNodeSession, RaiseFeatureLevelInput, ReplicationGroupState } from './types.js'

/**
 * Returns whether every member of a group replays triggers, views, renames, and column drops, together with the guard
 * that silences a trigger while its node applies changes, which the group's feature level states once an operator
 * raises it.
 *
 * @param state - The group state that the node holds, or `null` before it has read one.
 * @returns `true` from feature level 3, and `false` below it and without a state.
 *
 * @internal
 */
export function replicatesSchemaObjects(state: ReplicationGroupState | null): boolean {
  return state !== null && state.featureLevel >= REPLICATED_SCHEMA_OBJECTS_FEATURE_LEVEL
}

/**
 * Checks the fields of a feature level raise before a coordinator reads the group.
 *
 * @param input - The raise.
 * @throws TypeError for an empty cluster or group ID.
 * @throws RangeError for a level that is not a whole number of at least 1.
 *
 * @internal
 */
export function assertRaiseFeatureLevelInput(input: RaiseFeatureLevelInput): void {
  assertNonEmpty(input.clusterId, 'clusterId')
  assertNonEmpty(input.groupId, 'groupId')
  assertFeatureLevel(input.featureLevel)
}

/**
 * Returns the highest group feature level that a session supports.
 *
 * @param session - The node's live session.
 * @returns The level that the session registers, or 1 for a session that registers none.
 *
 * @internal
 */
export function supportedFeatureLevel(session: CoordinatorNodeSession): number {
  return session.featureLevel ?? FIRST_FEATURE_LEVEL
}

export function assertMemberFeatureLevels(
  members: readonly string[],
  level: number,
  sessionFor: (nodeId: string) => CoordinatorNodeSession | null,
): void {
  for (const nodeId of members) {
    const session = sessionFor(nodeId)
    if (!session) {
      throw new RangeError(
        `Node '${nodeId}' holds no live session, so the coordinator cannot show that it supports feature level ${level}`,
      )
    }
    const supported = supportedFeatureLevel(session)
    assertFeatureLevel(supported)
    if (supported < level)
      throw new RangeError(
        `Node '${nodeId}' supports feature level ${supported}, lower than the requested level ${level}`,
      )
  }
}

/**
 * Returns the group state after a raise of its feature level, which needs a live session from every member that
 * supports the new level. The raise also records the current term as one in which the in-sync set held a majority,
 * because a record that a lower level wrote can lack that fact. A raise to level 6 or 7 also needs every shared node in
 * the cluster to support the new level, because any of them can hold the controller lease and rewrite the group's record
 * without the fields that its release lacks. Every raise removes the voters' takeover reports, because a report holds the
 * fields of the level at which its voter sends it. The raise to level 7 also records the newest version in the
 * coordinator's store, so that the voters compare only the versions that a primary records after the raise.
 *
 * @param state - The group state that the coordinator holds.
 * @param input - The level to raise the group to.
 * @param sessionFor - Returns a member's live session, or null when the member holds none.
 * @param clusterSessions - Every live session in the group's cluster, which a raise to level 6 or 7 reads.
 * @param nowMs - The time to record as the state's last change.
 * @param newestVersion - The newest version in the coordinator's store when the coordinator reads `state`.
 * @returns The new state, or `state` itself when the group is already at that level. While a shared node of an
 * earlier release holds a live session, a pending upgrade to level 6 returns a state without that upgrade.
 * @throws RangeError for a level lower than the group's, for a member without a live session that supports it, and
 * for a raise to level 6 or 7 while a shared node that lacks the level holds a live session.
 *
 * @internal
 */
export function nextFeatureLevelState(
  state: ReplicationGroupState,
  input: RaiseFeatureLevelInput,
  sessionFor: (nodeId: string) => CoordinatorNodeSession | null,
  clusterSessions: Iterable<CoordinatorNodeSession>,
  nowMs: number,
  newestVersion: bigint,
): ReplicationGroupState {
  if (input.featureLevel < state.featureLevel) {
    throw new RangeError(
      `Replication group '${state.groupId}' is at feature level ${state.featureLevel}, and a feature level is never lowered`,
    )
  }
  if (input.featureLevel === state.featureLevel) return state
  const older =
    input.featureLevel >= PAGE_FEATURE_LEVEL ? olderHostedSession(clusterSessions, input.featureLevel) : undefined
  if (state.pageUpgrade) {
    if (input.featureLevel !== PAGE_FEATURE_LEVEL) throw new RangeError('The group has a pending upgrade snapshot')
    return pageUpgradeState(state, input, sessionFor, nowMs, older)
  }
  assertMemberFeatureLevels(groupMemberIds(state), input.featureLevel, sessionFor)
  if (input.featureLevel === PAGE_FEATURE_LEVEL) return pageUpgradeState(state, input, sessionFor, nowMs, older)
  if (input.featureLevel > PAGE_FEATURE_LEVEL && state.featureLevel < PAGE_FEATURE_LEVEL)
    throw new RangeError('A group must switch to page replication at level 6 first')
  if (older)
    throw new RangeError(
      `Node '${older.nodeId}' supports feature level ${older.featureLevel}, lower than the requested level ${input.featureLevel}, and while it holds a live session it can take the controller lease and rewrite the group's record without the fields of that level`,
    )
  const inSyncMajorityTerm = state.inSyncMajorityTerm > state.primaryTerm ? state.inSyncMajorityTerm : state.primaryTerm
  const { historyTails: _cleared, ...rest } = state
  return {
    ...rest,
    featureLevel: input.featureLevel,
    inSyncMajorityTerm,
    updatedAtMs: nowMs,
    ...(input.featureLevel >= COMMIT_VERSION_FEATURE_LEVEL ? { commitVersionFloor: newestVersion } : {}),
  }
}
