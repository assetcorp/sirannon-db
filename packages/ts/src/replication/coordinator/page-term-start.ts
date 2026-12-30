import type { UpdateInSyncSetInput } from './group-inputs.js'
import { lacksVersionFloor } from './page-record.js'
import type { ReplicationGroupState } from './types.js'

const PAGE_ID_PATTERN = /^[0-9a-f]{32}$/

/**
 * Returns the group state after a primary of a group at feature level 6 or higher records the start of its term, which
 * sets the durability point to the primary's page commit and restores the group's page snapshot ID when the record
 * lacks it.
 *
 * A release before level 6 drops the snapshot ID and the commit ID when it rewrites the record. The primary restores
 * the snapshot ID from its file in the write that records its commit, and the coordinator takes that ID only while the
 * record lacks one. Once the record holds an ID, an update must name that ID or leave it out.
 *
 * A release before level 7 drops the version floor when it rewrites the record, so this write records the newest version
 * in the coordinator's store as the floor of a level 7 group whose record lacks one.
 *
 * The new durability point can have a lower sequence than the previous one, because the controller can promote an
 * in-sync voter that lacks an unconfirmed commit of the former primary. A primary sends a commit ID only in this
 * write, so every other update keeps the durability point.
 *
 * @param state - The group state that the coordinator holds, at this primary's term and with this primary named.
 * @param input - The primary's update, which names its term, its node ID, its commit ID, and its sequence.
 * @param nowMs - The time of the change.
 * @param newestVersion - The newest version in the coordinator's store when the coordinator reads `state`.
 * @returns The group state with the new durability point, commit ID, and snapshot ID.
 * @throws RangeError when the update names no term or primary, carries a malformed ID, gives no snapshot ID for a
 * record that lacks one, or names a snapshot ID other than the one that the record holds.
 * @internal
 */
export function nextPageDurabilityState(
  state: ReplicationGroupState,
  input: UpdateInSyncSetInput,
  nowMs: number,
  newestVersion: bigint,
): ReplicationGroupState {
  const { durabilityCommitId, durabilityPointSeq, pageSnapshotId } = input
  if (
    durabilityCommitId === undefined ||
    !PAGE_ID_PATTERN.test(durabilityCommitId) ||
    input.expectedPrimaryTerm !== state.primaryTerm ||
    !input.expectedPrimaryNodeId ||
    durabilityPointSeq === undefined
  )
    throw new RangeError('Invalid page durability point')
  if (pageSnapshotId !== undefined && !PAGE_ID_PATTERN.test(pageSnapshotId))
    throw new RangeError('Invalid page snapshot ID')
  if (state.pageSnapshotId !== undefined && pageSnapshotId !== undefined && pageSnapshotId !== state.pageSnapshotId)
    throw new RangeError("The page snapshot ID differs from the group's")
  const snapshot = state.pageSnapshotId ?? pageSnapshotId
  if (snapshot === undefined) throw new RangeError("The group's record lacks its page snapshot ID")
  return {
    ...state,
    durabilityPointSeq,
    durabilityCommitId,
    pageSnapshotId: snapshot,
    ...(lacksVersionFloor(state) ? { commitVersionFloor: newestVersion } : {}),
    updatedAtMs: nowMs,
  }
}
