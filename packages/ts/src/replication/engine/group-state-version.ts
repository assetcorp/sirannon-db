import { PAGE_FEATURE_LEVEL, ROW_EXPIRY_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { ProtocolVersionMismatchError, TopologyError } from '../errors.js'
import { SUPPORTED_FEATURE_LEVEL } from './constants.js'
import type { ReplicationEngine } from './engine.js'
import { abortTransactionStream } from './transaction-stream.js'

const refused = new WeakMap<ReplicationEngine, ReplicationGroupState>()

/**
 * Tells an operator what a node needs before it can replicate pages.
 *
 * @internal
 */
export const PAGE_REQUIREMENTS =
  "'@delali/sirannon-sqlite' and a better-sqlite3 driver that you create with 'rowCounts: true' or 'encryption: true'"

export function errorDetails(engine: ReplicationEngine, state: ReplicationGroupState | null): Record<string, unknown> {
  return {
    currentPrimary: state?.currentPrimary ?? null,
    primaryTerm: state?.primaryTerm.toString(),
    replicationGroupId: engine.config.coordinator?.groupId,
  }
}

/**
 * Returns whether a database is a regular file, which page replication replaces when it installs a snapshot. A
 * database in memory or behind a `file:` URI has no such file.
 *
 * @param path - The path that opened the database.
 * @returns True for a file path.
 * @internal
 */
export function isDatabaseFilePath(path: string): boolean {
  return path !== '' && path !== ':memory:' && !path.startsWith('file:')
}

/**
 * Returns the highest group feature level at which this node can replicate its database.
 *
 * @param engine - The database's engine.
 * @returns The level that the driver and the database's path allow on a shared node, or 3 on a private node.
 * @internal
 */
export function supportedGroupLevel(engine: ReplicationEngine): number {
  if (!engine.host) return SUPPORTED_FEATURE_LEVEL
  const level = engine.host.featureLevel
  return isDatabaseFilePath(engine.database.path) ? level : Math.min(level, ROW_EXPIRY_FEATURE_LEVEL)
}

/**
 * Returns what this node lacks for a group that replicates pages.
 *
 * @param engine - The database's engine on a shared node.
 * @returns One sentence for the operator.
 * @internal
 */
export function missingForPages(engine: ReplicationEngine): string {
  return isDatabaseFilePath(engine.database.path)
    ? `Page replication needs ${PAGE_REQUIREMENTS} on this node`
    : 'Page replication needs a database that you open from a file path'
}

export function assertSupportedFeatureLevel(engine: ReplicationEngine, state: ReplicationGroupState): void {
  const supported = supportedGroupLevel(engine)
  if (!Number.isSafeInteger(state.featureLevel) || state.featureLevel < 1 || state.featureLevel > supported) {
    const advice =
      engine.host && supported < PAGE_FEATURE_LEVEL && state.featureLevel >= PAGE_FEATURE_LEVEL
        ? `. ${missingForPages(engine)}`
        : ''
    throw new ProtocolVersionMismatchError(
      `Replication group '${state.groupId}' runs at feature level ${state.featureLevel}, and this node supports levels up to ${supported}${advice}`,
      { ...errorDetails(engine, state), groupFeatureLevel: state.featureLevel, supportedFeatureLevel: supported },
    )
  }
  if (state.retiredToClusterId !== undefined)
    throw new TopologyError(`Replication group moved to cluster '${state.retiredToClusterId}'`)
}

export function acceptsGroupState(engine: ReplicationEngine, next: ReplicationGroupState | null): boolean {
  if (!next) return true
  const latest = engine.coordinatorState ?? refused.get(engine)
  if (
    latest &&
    next.storeId === latest.storeId &&
    (next.observedRevision ?? next.version) < (latest.observedRevision ?? latest.version)
  ) {
    if (!engine.coordinatorState) assertSupportedFeatureLevel(engine, latest)
    return false
  }
  try {
    assertSupportedFeatureLevel(engine, next)
  } catch (error) {
    refused.set(engine, next)
    engine.coordinatorState = null
    engine.coordinatorAuthority = false
    void abortTransactionStream(engine)
    engine.peerTracker.recheckWaiters()
    throw error
  }
  if (!engine.coordinatorState) refused.delete(engine)
  return true
}
