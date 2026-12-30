/**
 * The number of sequences that the primary of a page group skips for each new primary term.
 *
 * @internal
 */
export const SKIPPED_SEQUENCES_PER_TERM = 2n ** 32n

/**
 * A range of sequences that no change in the log can hold, because the primary of a new term skips it.
 *
 * @internal
 */
export interface ChangeLogGap {
  /** The highest sequence that the log can assign before the gap. */
  readonly after: bigint
  /** The last skipped sequence. The next change takes the sequence above it. */
  readonly through: bigint
}

/**
 * Returns whether a resume cursor lies among the skipped sequences. Such a cursor comes from a former primary whose
 * change the group does not hold.
 *
 * @param cursor - The highest sequence that the subscriber holds.
 * @param gaps - The gaps of the change log.
 * @returns True when the subscriber has to read its data again.
 * @internal
 */
export function liesInGap(cursor: bigint, gaps: readonly ChangeLogGap[]): boolean {
  return gaps.some(gap => cursor > gap.after && cursor < gap.through)
}

/**
 * Moves a resume cursor past every gap that directly follows it, because the subscriber misses no change there.
 *
 * @param cursor - The highest sequence that the subscriber holds.
 * @param gaps - The gaps of the change log, in ascending order.
 * @returns The last sequence before the next change that the log can hold for the subscriber.
 * @internal
 */
export function skipGapsAfter(cursor: bigint, gaps: readonly ChangeLogGap[]): bigint {
  let position = cursor
  for (const gap of gaps) if (gap.after === position) position = gap.through
  return position
}
