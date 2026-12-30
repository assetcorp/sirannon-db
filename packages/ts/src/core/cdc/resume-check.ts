import type { SQLiteConnection } from '../driver/types.js'
import { selectChangeLogTerm } from '../system-catalog/change-log-gaps-meta.js'
import { selectMaxAssignedChangeSeq } from '../system-catalog/index.js'
import { type ChangeLogGap, liesInGap, skipGapsAfter } from './change-log-gaps.js'
import type { ChangeTracker } from './change-tracker.js'
import { needsResync } from './primed-subscription.js'

/**
 * The range of sequences that the changes of one log can hold.
 *
 * @internal
 */
export interface LogExtent {
  /** The sequence of the newest change, which stays the same when retention deletes that change. */
  readonly end: bigint
  /** The ranges that the primaries of a page group skip, in ascending order. */
  readonly gaps: readonly ChangeLogGap[]
}

/**
 * Returns the range of sequences that the changes of a database's log can hold, and stores the skipped ranges on the
 * tracker.
 *
 * @param conn - The connection to read through.
 * @param tracker - The tracker that polls the log.
 * @returns The newest sequence and the skipped ranges.
 * @internal
 */
export async function readLogExtent(conn: SQLiteConnection, tracker: ChangeTracker): Promise<LogExtent> {
  const end = await selectMaxAssignedChangeSeq(conn, tracker.changeLogTable)
  tracker.gaps = (await selectChangeLogTerm(conn))?.gaps ?? []
  return { end, gaps: tracker.gaps }
}

/**
 * Returns whether a cursor belongs to a change that the log never holds, because the cursor is above the newest
 * sequence or inside a skipped range.
 *
 * @param cursor - The highest sequence that the subscriber holds.
 * @param extent - The range of sequences that the log can hold.
 * @returns True when the subscriber has to read its data again.
 * @internal
 */
export function liesOutsideLog(cursor: bigint, { end, gaps }: LogExtent): boolean {
  return cursor > end || liesInGap(cursor, gaps)
}

/**
 * Returns whether the log lacks a change that a subscriber has yet to receive.
 *
 * @param cursor - The highest sequence that the subscriber holds.
 * @param minSeq - The lowest sequence in the log, or null when the log is empty.
 * @param boundary - The highest sequence that the database's change feed holds.
 * @param extent - The range of sequences that the log can hold.
 * @returns True when the subscriber has to read its data again.
 * @internal
 */
export function missesChanges(
  cursor: bigint,
  minSeq: bigint | null,
  boundary: bigint,
  { end, gaps }: LogExtent,
): boolean {
  return needsResync(skipGapsAfter(cursor, gaps), minSeq, end > boundary ? end : boundary)
}
