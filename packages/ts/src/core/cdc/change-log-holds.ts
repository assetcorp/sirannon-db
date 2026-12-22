/**
 * Returns the highest change-log sequence that pruning can delete without taking a change from one reader of the log, or
 * `null` while that reader needs nothing kept.
 *
 * @internal
 */
export type ChangeLogBound = () => bigint | null

/**
 * Holds the bound of every reader in this process that has yet to read part of a database's change log.
 *
 * @internal
 */
export class ChangeLogHolds {
  private readonly held = new Set<{ bound: ChangeLogBound }>()

  /**
   * Registers a reader's bound.
   *
   * @param bound - The bound, which every prune reads again.
   * @returns A function that removes the bound.
   */
  add(bound: ChangeLogBound): () => void {
    const entry = { bound }
    this.held.add(entry)
    return () => {
      this.held.delete(entry)
    }
  }

  /**
   * Returns the lowest bound of every reader.
   *
   * @returns That sequence, or `null` while no reader needs a change kept.
   */
  lowest(): bigint | null {
    let lowest: bigint | null = null
    for (const { bound } of this.held) {
      const seq = bound()
      if (seq !== null && (lowest === null || seq < lowest)) lowest = seq
    }
    return lowest
  }
}
