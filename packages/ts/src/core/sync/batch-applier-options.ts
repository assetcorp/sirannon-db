import type { ChangeTracker } from '../cdc/change-tracker.js'
import type { SQLiteConnection } from '../driver/types.js'
import type { openStreamedRows } from '../system-catalog/streamed-rows-table.js'
import type { TriggerGuardSource } from './apply-scope.js'
import type { ColumnVersions } from './column-versions/types.js'
import type { RowKey } from './row-identity.js'
import type { ApplyResult, ConflictResolver, ReplicationChange } from './types.js'

/**
 * States whether a node records each schema change that it applies from a peer in its change log. A node in a
 * coordinator group uses `'logged'`, so that its change-log history holds every schema change that it applied, and
 * every other node uses `'unlogged'`.
 *
 * @internal
 */
export type AppliedSchemaChanges = 'logged' | 'unlogged'

export interface ApplyTally {
  applied: number
  skipped: number
  conflicts: number
  writtenRows: Set<string>
  keys?: Map<string, RowKey>
  versions?: ColumnVersions
  priorRows?: Awaited<ReturnType<typeof openStreamedRows>>
}

export interface ApplyGroupOptions {
  sourceNodeId: string
  txId: string
  changes: readonly ReplicationChange[]
  resolver: ConflictResolver | ((table: string) => ConflictResolver)
  withinTx?: (tx: SQLiteConnection) => Promise<void>
}

export interface StagedGroupEntry {
  seq: bigint
  change: ReplicationChange
}

export interface StagedGroupSource {
  nextBatch(afterSeq: bigint): Promise<readonly StagedGroupEntry[]>
}

export interface ApplyStagedGroupOptions {
  source: StagedGroupSource
  replicationSource?: string
  resolver: ConflictResolver | ((table: string) => ConflictResolver)
  withinTx?: (tx: SQLiteConnection) => Promise<void>
}

export interface StagedGroupResult extends ApplyResult {
  maxHlc: string
  lastSeq: bigint | null
}

/**
 * Configures a batch applier beyond the connection, the node, and the clock that every applier needs.
 *
 * @internal
 */
export interface BatchApplierOptions {
  /** Allows complete row transactions from one peer to share a flush when the engine uses its built-in resolver. */
  groupReplicationWrites?: boolean
  watchCreated?: () => boolean
  /** Holds the change tracker whose triggers the applier refreshes after a schema change. */
  tracker?: ChangeTracker
  /** Names the change-log table, which defaults to the standard one. */
  changesTable?: string
  /** Runs inside each apply transaction before the applier writes any row. */
  beforeApply?: (tx: SQLiteConnection) => Promise<void>
  /** Names whether the applier records each applied schema change in the change log, which defaults to `'unlogged'`. */
  appliedSchemaChanges?: AppliedSchemaChanges
  /** Says who decides each trigger's guard, which defaults to `'local'`; a replication replica uses `'received'`. */
  triggerGuards?: TriggerGuardSource
  /** Says whether the registry has row expiry, without which a replica refuses an expiry rule from its primary. */
  rowExpiry?: boolean
}
