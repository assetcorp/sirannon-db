import type { SetReplicationGroupStateInput } from './group-inputs.js'
import {
  buildReplicationGroupState,
  COMMIT_VERSION_FEATURE_LEVEL,
  FIRST_FEATURE_LEVEL,
  groupMemberIds,
  isGroupMember,
  PAGE_FEATURE_LEVEL,
} from './group-rules.js'
import type { ReplicationGroupState } from './types.js'

export function prepareGroupOverwrite(
  input: SetReplicationGroupStateInput,
  current: ReplicationGroupState | null,
  now: number,
  newestVersion: bigint,
): { state: ReplicationGroupState; membersToCheck: string[] } {
  if (current?.pageUpgrade) throw new RangeError('The group has a pending upgrade snapshot')
  const previous = current?.featureLevel ?? FIRST_FEATURE_LEVEL
  const featureLevel = input.featureLevel ?? previous
  if (featureLevel < previous)
    throw new RangeError(
      `Replication group '${input.groupId}' is at feature level ${previous}, and a feature level is never lowered`,
    )
  const lostSnapshot =
    featureLevel >= PAGE_FEATURE_LEVEL && previous >= PAGE_FEATURE_LEVEL && current?.pageSnapshotId === undefined
  const state = buildReplicationGroupState(
    {
      ...input,
      featureLevel,
      inSyncMajorityTerm: input.inSyncMajorityTerm ?? input.primaryTerm ?? 0n,
    },
    now,
    lostSnapshot ? null : undefined,
  )
  if (featureLevel >= COMMIT_VERSION_FEATURE_LEVEL)
    state.commitVersionFloor = current?.commitVersionFloor ?? newestVersion
  const members = groupMemberIds(state)
  if (featureLevel === previous) {
    const added = current && featureLevel > FIRST_FEATURE_LEVEL ? members.filter(id => !isGroupMember(current, id)) : []
    return { state, membersToCheck: added }
  }
  if (current) {
    if (state.inSyncMajorityTerm < state.primaryTerm) state.inSyncMajorityTerm = state.primaryTerm
    if (state.inSyncMajorityTerm < current.inSyncMajorityTerm) state.inSyncMajorityTerm = current.inSyncMajorityTerm
  }
  return { state, membersToCheck: current ? [...new Set([...groupMemberIds(current), ...members])] : members }
}
