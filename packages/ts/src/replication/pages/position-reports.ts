import type { ReplicationGroupState } from '../coordinator/types.js'

interface CommitHistory {
  contains(commitId: string, sequence: bigint): Promise<boolean>
}

/**
 * Returns whether this node's history is at least as new as the commit that another voter reports.
 *
 * The group's durability commit has to be in this node's history first. A report from below the durability point is
 * then no higher, because a primary that lowers that point raises its assigned sequence to the previous one before it
 * confirms a write, so a voter below the point holds no confirmed write that this node lacks.
 *
 * @param history - This node's page history.
 * @param state - The group state that holds the durability point.
 * @param commitId - The latest commit in the voter's history.
 * @param sequence - The sequence of that commit.
 * @returns False when the voter can hold a confirmed write that this node lacks.
 * @internal
 */
export async function includesReport(
  history: CommitHistory,
  state: ReplicationGroupState,
  commitId: string,
  sequence: bigint,
): Promise<boolean> {
  const { durabilityCommitId, durabilityPointSeq } = state
  if (durabilityCommitId !== undefined) {
    if (!(await history.contains(durabilityCommitId, durabilityPointSeq))) return false
    if (sequence < durabilityPointSeq) return true
  }
  return history.contains(commitId, sequence)
}
