import type { SQLiteConnection } from '../driver/types.js'
import { CHANGES_TABLE, DEVICE_CURSORS_TABLE, META_TABLE } from '../internal-tables.js'
import { SEQ_STRING_RE } from '../sync/validators.js'
import {
  deleteExpiredDeviceCursors,
  selectMetaValue,
  selectMinDeviceCursorBoundary,
  selectTableExists,
} from '../system-catalog/index.js'

/** How long the change log keeps a change when no setting says otherwise, which is one hour. @internal */
export const DEFAULT_CHANGE_LOG_RETENTION_MS = 3_600_000

export const DEFAULT_DEVICE_CURSOR_RETENTION_MS = 30 * 24 * 3_600_000

export const DEVICE_SYNC_PUSHED_SEQ_META_KEY = 'device_sync_pushed_seq'

export interface DeviceRetentionPolicy {
  cursorRetentionMs: number
  maxChangesHeldForDevice: number
}

export interface ChangeRetentionOptions {
  cdcRetention?: number
  deviceCursorRetention?: number
  maxChangesHeldForDevice?: number
}

/**
 * Deletes the cursor of every device that has passed one of the policy's limits, so that the device holds back no
 * change and downloads a snapshot when it returns.
 *
 * @param conn - The writer connection.
 * @param policy - How long and how many changes a device cursor can hold back.
 * @returns The number of cursors deleted, which is zero when no device has ever acknowledged a change.
 * @internal
 */
export async function dropExpiredDeviceCursors(conn: SQLiteConnection, policy: DeviceRetentionPolicy): Promise<number> {
  if (!(await selectTableExists(conn, DEVICE_CURSORS_TABLE))) return 0

  const cutoff = Date.now() / 1000 - policy.cursorRetentionMs / 1000
  return deleteExpiredDeviceCursors(conn, CHANGES_TABLE, {
    idleCutoff: cutoff,
    changeAgeCutoff: cutoff,
    maxChangesHeldForDevice: policy.maxChangesHeldForDevice,
  })
}

/**
 * Returns the highest sequence that pruning can delete without taking a change from device sync. On a server, that is
 * the sequence below the first change that waits for a device whose cursor is below `belowSeq`. On a device, it is the
 * push position that the file records, so that a process that restarts keeps every local change that the device has yet
 * to push, even before its sync loop starts.
 *
 * @param conn - The connection to read the tables through, in a database that holds a change log.
 * @param belowSeq - The highest sequence that the caller would delete.
 * @returns That sequence, or `null` when device sync needs no change kept.
 * @internal
 */
export async function selectDeviceSyncBoundary(conn: SQLiteConnection, belowSeq: bigint): Promise<bigint | null> {
  const pushed = await selectDurablePushCursor(conn)
  const acknowledged = (await selectTableExists(conn, DEVICE_CURSORS_TABLE))
    ? await selectMinDeviceCursorBoundary(conn, CHANGES_TABLE, belowSeq)
    : null
  if (pushed === null || acknowledged === null) return pushed ?? acknowledged
  return pushed < acknowledged ? pushed : acknowledged
}

/**
 * Returns the position up to which this device has pushed its local changes, as the file records it.
 *
 * @param conn - The connection to read the table through.
 * @returns That position, or `null` when the database has never synced as a device or the stored value is malformed.
 * @internal
 */
export async function selectDurablePushCursor(conn: SQLiteConnection): Promise<bigint | null> {
  if (!(await selectTableExists(conn, META_TABLE))) return null
  const value = await selectMetaValue(conn, DEVICE_SYNC_PUSHED_SEQ_META_KEY)
  return value !== null && SEQ_STRING_RE.test(value) ? BigInt(value) : null
}
