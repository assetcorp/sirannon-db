import {
  assertFeatureLevel,
  assertNonEmpty,
  FIRST_FEATURE_LEVEL,
  groupMemberIds,
  PAGE_FEATURE_LEVEL,
  REPLICATED_SCHEMA_OBJECTS_FEATURE_LEVEL,
} from './group-rules.js'
import { pageUpgradeState } from './page-upgrade.js'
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
 * because a record that a lower level wrote can lack that fact.
 *
 * @param state - The group state that the coordinator holds.
 * @param input - The level to raise the group to.
 * @param sessionFor - Returns a member's live session, or null when the member holds none.
 * @param nowMs - The time to record as the state's last change.
 * @returns The new state, or `state` itself when the group is already at that level.
 * @throws RangeError for a level lower than the group's, and for a member without a live session that supports it.
 *
 * @internal
 */
export function nextFeatureLevelState(
  state: ReplicationGroupState,
  input: RaiseFeatureLevelInput,
  sessionFor: (nodeId: string) => CoordinatorNodeSession | null,
  nowMs: number,
): ReplicationGroupState {
  if (input.featureLevel < state.featureLevel) {
    throw new RangeError(
      `Replication group '${state.groupId}' is at feature level ${state.featureLevel}, and a feature level is never lowered`,
    )
  }
  if (input.featureLevel === state.featureLevel) return state
  if (state.pageUpgrade) {
    if (input.featureLevel !== PAGE_FEATURE_LEVEL) throw new RangeError('The group has a pending upgrade snapshot')
    return pageUpgradeState(state, input, sessionFor, nowMs)
  }
  assertMemberFeatureLevels(groupMemberIds(state), input.featureLevel, sessionFor)
  if (input.featureLevel === PAGE_FEATURE_LEVEL) return pageUpgradeState(state, input, sessionFor, nowMs)
  if (input.featureLevel > PAGE_FEATURE_LEVEL && state.featureLevel < PAGE_FEATURE_LEVEL)
    throw new RangeError('A group must switch to page replication at level 6 first')
  const inSyncMajorityTerm = state.inSyncMajorityTerm > state.primaryTerm ? state.inSyncMajorityTerm : state.primaryTerm
  return { ...state, featureLevel: input.featureLevel, inSyncMajorityTerm, updatedAtMs: nowMs }
}
