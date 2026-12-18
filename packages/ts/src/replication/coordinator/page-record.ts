import { PAGE_FEATURE_LEVEL } from './group-rules.js'
import type { ReplicationGroupState } from './types.js'

/**
 * Returns true when a group replicates pages, which holds for every group at feature level 6 or higher, including one
 * whose coordinator record lacks the page snapshot ID because a release before level 6 rewrote the record.
 *
 * @param state - The group state to check, or null or undefined before the node reads one.
 * @returns False for a group below level 6 and when no state is given.
 * @internal
 */
export function replicatesPages(state: ReplicationGroupState | null | undefined): boolean {
  return (state?.featureLevel ?? 0) >= PAGE_FEATURE_LEVEL
}
