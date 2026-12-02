export function assertNonEmpty(value: string, name: string): void {
  if (typeof value !== 'string' || value.length === 0) {
    throw new TypeError(`${name} must not be empty`)
  }
}

export function assertPositiveTtl(ttlMs: number): void {
  if (!Number.isSafeInteger(ttlMs) || ttlMs <= 0) {
    throw new RangeError('ttlMs must be a positive safe integer')
  }
}

export function assertNonNegativeTerm(term: bigint): void {
  if (term < 0n) {
    throw new RangeError('primaryTerm must not be negative')
  }
}

export function assertNonNegativeSeq(seq: bigint, name: string): void {
  if (seq < 0n) {
    throw new RangeError(`${name} must not be negative`)
  }
}

export function assertSubset(values: string[], allowed: string[], name: string): void {
  const allowedSet = new Set(allowed)
  for (const value of values) {
    if (!allowedSet.has(value)) {
      throw new RangeError(`${name} contains node id '${value}' that is not configured for the replication group`)
    }
  }
}

export function assertPrimaryInGroup(primary: { nodeId: string } | null, votingDataBearingNodeIds: string[]): void {
  if (!primary) return
  assertNonEmpty(primary.nodeId, 'primary.nodeId')
  if (!votingDataBearingNodeIds.includes(primary.nodeId)) {
    throw new RangeError(`Primary node '${primary.nodeId}' is not configured for the replication group`)
  }
}

export function assertNoInSyncAdditions(previous: string[], next: string[]): void {
  const previousSet = new Set(previous)
  for (const nodeId of next) {
    if (!previousSet.has(nodeId)) {
      throw new RangeError(`Node '${nodeId}' cannot be added to the in-sync set without catch-up proof`)
    }
  }
}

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
