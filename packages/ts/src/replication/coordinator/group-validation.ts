/**
 * Checks that an identifier contains a string with at least one character.
 * @param value - The identifier.
 * @param name - The field to report when the value is invalid.
 * @throws TypeError when the identifier is empty.
 * @internal
 */
export function assertNonEmpty(value: string, name: string): void {
  if (typeof value !== 'string' || value.length === 0) {
    throw new TypeError(`${name} must not be empty`)
  }
}

/**
 * Checks the lifetime of a coordinator lease.
 * @param ttlMs - The lifetime in milliseconds.
 * @throws RangeError when the lifetime is outside the positive safe integers.
 * @internal
 */
export function assertPositiveTtl(ttlMs: number): void {
  if (!Number.isSafeInteger(ttlMs) || ttlMs <= 0) {
    throw new RangeError('ttlMs must be a positive safe integer')
  }
}

/**
 * Checks the term of a primary.
 * @param term - The term to validate.
 * @throws RangeError when the term is negative.
 * @internal
 */
export function assertNonNegativeTerm(term: bigint): void {
  if (term < 0n) {
    throw new RangeError('primaryTerm must not be negative')
  }
}

/**
 * Checks a replication log position.
 * @param seq - The position in the log.
 * @param name - The field to report when the position is invalid.
 * @throws RangeError when the position is negative.
 * @internal
 */
export function assertNonNegativeSeq(seq: bigint, name: string): void {
  if (seq < 0n) {
    throw new RangeError(`${name} must not be negative`)
  }
}

/**
 * Checks that each listed node belongs to the group.
 * @param values - The member IDs to validate.
 * @param allowed - The configured node IDs.
 * @param name - The field to report for an unknown member.
 * @throws RangeError for an unconfigured node.
 * @internal
 */
export function assertSubset(values: string[], allowed: string[], name: string): void {
  const allowedSet = new Set(allowed)
  for (const value of values) {
    if (!allowedSet.has(value)) {
      throw new RangeError(`${name} contains node id '${value}' that is not configured for the replication group`)
    }
  }
}

/**
 * Checks that the configured voters include the primary.
 * @param primary - The primary or null when the group has none.
 * @param votingDataBearingNodeIds - The voters that store a copy.
 * @throws RangeError when the primary is outside the group.
 * @internal
 */
export function assertPrimaryInGroup(primary: { nodeId: string } | null, votingDataBearingNodeIds: string[]): void {
  if (!primary) return
  assertNonEmpty(primary.nodeId, 'primary.nodeId')
  if (!votingDataBearingNodeIds.includes(primary.nodeId)) {
    throw new RangeError(`Primary node '${primary.nodeId}' is not configured for the replication group`)
  }
}

/**
 * Checks an update that can remove nodes from the in-sync set.
 * @param previous - The in-sync members before the update.
 * @param next - The in-sync members after the update.
 * @throws RangeError when the update adds a member.
 * @internal
 */
export function assertNoInSyncAdditions(previous: string[], next: string[]): void {
  const previousSet = new Set(previous)
  for (const nodeId of next) {
    if (!previousSet.has(nodeId)) {
      throw new RangeError(`Node '${nodeId}' cannot be added to the in-sync set without catch-up proof`)
    }
  }
}

/**
 * Returns the node IDs in their supplied order after checking each identifier.
 * @param nodeIds - The node IDs to check.
 * @param name - The field that holds the IDs.
 * @returns A copy of the validated IDs.
 * @throws RangeError for a duplicate ID.
 * @internal
 */
export function normaliseNodeIds(nodeIds: string[], name: string): string[] {
  const seen = new Set<string>()
  const result: string[] = []
  for (const nodeId of nodeIds) {
    assertNonEmpty(nodeId, `${name} entry`)
    if (seen.has(nodeId)) {
      throw new RangeError(`${name} contains duplicate node id '${nodeId}'`)
    }
    seen.add(nodeId)
    result.push(nodeId)
  }
  return result
}
