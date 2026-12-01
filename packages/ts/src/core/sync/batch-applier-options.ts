import type { ChangeTracker } from '../cdc/change-tracker.js'
import type { SQLiteConnection } from '../driver/types.js'
import type { TriggerGuardSource } from './apply-scope.js'

/**
 * States whether a node records each schema change that it applies from a peer in its change log. A node in a
 * coordinator group uses `'logged'`, so that its change-log history holds every schema change that it applied, and
 * every other node uses `'unlogged'`.
 *
 * @internal
 */
export type AppliedSchemaChanges = 'logged' | 'unlogged'

/**
 * Configures a batch applier beyond the connection, the node, and the clock that every applier needs.
 *
 * @internal
 */
export interface BatchApplierOptions {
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
}
