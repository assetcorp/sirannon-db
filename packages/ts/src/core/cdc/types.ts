import type { CaptureShape } from './capture-shape.js'

export type {
  ChangeEvent,
  ChangeOperation,
  Subscription,
  SubscriptionBuilder,
} from '../types.js'

/**
 * Describes one row of the change log table.
 *
 * @internal
 */
export interface ChangeRow {
  seq: number
  table_name: string
  operation: 'INSERT' | 'UPDATE' | 'DELETE'
  row_id: number | string
  changed_at: number
  old_data: string | null
  new_data: string | null
  node_id?: string
  tx_id?: string
  hlc?: string
}

/**
 * Describes one column of a watched table, as `PRAGMA table_info` returns it.
 *
 * @internal
 */
export interface ColumnInfo {
  cid: number
  name: string
  type: string
  notnull: number
  dflt_value: string | null
  pk: number
}

/**
 * Describes one watched table, by its stored name, with the capture shape that its change-capture triggers use.
 *
 * @internal
 */
export interface WatchedTableInfo {
  table: string
  shape: CaptureShape
}

/**
 * Configures a change tracker's change log table and poll size.
 *
 * @public
 */
export interface ChangeTrackerOptions {
  /**
   * This setting has no effect, because the database keeps its change log within the `cdcRetention` that you open it
   * with, whichever trackers read the log.
   *
   * @deprecated Use {@link DatabaseOptions.cdcRetention}. It will be removed in 2.0.
   */
  retention?: number
  /**
   * The name of the change log table, which defaults to `_sirannon_changes`.
   */
  changesTable?: string
  /**
   * The number of changes that one poll requests, which defaults to 1000. A poll can return more, so that it ends on a transaction boundary.
   */
  pollBatchSize?: number
}
