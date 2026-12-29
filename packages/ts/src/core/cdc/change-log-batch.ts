import type { SQLiteConnection } from '../driver/types.js'
import { CHANGES_TABLE, DEVICE_CURSORS_TABLE, REPLACED_ROWS_TABLE } from '../internal-tables.js'
import { deleteVersionsOfPrunedDeletes } from '../sync/deleted-row-versions.js'
import { keepColumnVersionsOfDeletedChanges } from '../sync/local-column-versions.js'
import {
  deleteAllReplacedRows,
  deleteChangesUpToSeq,
  lockChangesForDelete,
  selectMinChangedAt,
  selectMinDeviceCursorWindowStart,
  selectNewestChangeBefore,
  selectOldestChangesEnd,
  selectTableExists,
} from '../system-catalog/index.js'
import type { ChangeLogGuard } from './change-log-guard.js'
import type { ChangeLogHolds } from './change-log-holds.js'
import { dropExpiredDeviceCursors, selectAcknowledgedByDevices, selectDurablePushCursor } from './device-retention.js'
import type { ChangeRetentionPolicy } from './server-retention.js'

const EXPIRY_SLACK_MS = 10

/**
 * The settings of {@link pruneOldestChanges}.
 *
 * @internal
 */
export interface PruneBatch {
  policy: ChangeRetentionPolicy
  holds: ChangeLogHolds
  guard: ChangeLogGuard
  /** The most changes to delete. */
  limit: number
  /** Whether the batch also deletes the expired device cursors, which one batch of each pass does. */
  dropsCursors: boolean
}

/**
 * Says what one call of {@link pruneOldestChanges} did.
 *
 * @internal
 */
export interface PrunedChanges {
  /** The number of changes deleted. */
  deleted: number
  /** How long the deletes took, in milliseconds, without the reads that cost the same for a batch of any size. */
  deletingMs: number
  /** Whether a further batch would delete nothing now. */
  finished: boolean
}

const NOTHING_PRUNED: PrunedChanges = { deleted: 0, deletingMs: 0, finished: true }

/**
 * Says when the oldest change and the oldest device cursor pass their windows, in milliseconds since the Unix epoch,
 * with `null` where the database holds none and `Infinity` where the setting keeps them for ever.
 *
 * @internal
 */
export interface ChangeLogExpiry {
  changes: number | null
  cursors: number | null
}

/**
 * Deletes the oldest changes that have passed the retention window and that no reader, device, or other node needs,
 * inside the caller's transaction.
 *
 * @param tx - The connection of that transaction.
 * @param batch - The retention policy, the bounds of every reader, and the size of the batch.
 * @returns The changes deleted, and whether a further batch could delete more now.
 * @internal
 */
export async function pruneOldestChanges(tx: SQLiteConnection, batch: PruneBatch): Promise<PrunedChanges> {
  await lockChangesForDelete(tx, CHANGES_TABLE)
  if (batch.dropsCursors) {
    await dropExpiredDeviceCursors(tx, batch.policy)
    if (await selectTableExists(tx, REPLACED_ROWS_TABLE)) await deleteAllReplacedRows(tx)
  }
  const cutoff = (Date.now() - batch.policy.retentionMs) / 1000
  const newestExpired = await selectNewestChangeBefore(tx, CHANGES_TABLE, cutoff)
  if (newestExpired === null) return NOTHING_PRUNED

  let through = lowerOf(newestExpired.seq, batch.holds.lowest())
  through = lowerOf(through, await batch.guard.boundary(tx, newestExpired))
  through = lowerOf(through, await selectDurablePushCursor(tx))
  let end = await selectOldestChangesEnd(tx, CHANGES_TABLE, through, batch.limit)
  if (end === null) return NOTHING_PRUNED
  const acknowledged = await selectAcknowledgedByDevices(tx, end)
  if (acknowledged < end) {
    through = acknowledged
    end = await selectOldestChangesEnd(tx, CHANGES_TABLE, through, batch.limit)
    if (end === null) return NOTHING_PRUNED
  }

  const startedAt = performance.now()
  await keepColumnVersionsOfDeletedChanges(tx, {
    localNodeId: batch.guard.nodeId,
    acceptsDeviceSync: batch.policy.acceptsDeviceSync,
    through: end,
  })
  await deleteVersionsOfPrunedDeletes(tx, end)
  await batch.guard.beforeDelete(tx, end)
  const deleted = await deleteChangesUpToSeq(tx, CHANGES_TABLE, end)
  return { deleted, deletingMs: performance.now() - startedAt, finished: end >= through }
}

/**
 * Reads when the change log next has something to delete.
 *
 * @param conn - The connection to read through.
 * @param policy - The retention policy.
 * @returns The times at which the oldest change and the oldest device cursor pass their windows.
 * @internal
 */
export async function readChangeLogExpiry(
  conn: SQLiteConnection,
  policy: ChangeRetentionPolicy,
): Promise<ChangeLogExpiry> {
  if (!(await selectTableExists(conn, CHANGES_TABLE))) return { changes: null, cursors: null }
  const oldestCursor = (await selectTableExists(conn, DEVICE_CURSORS_TABLE))
    ? await selectMinDeviceCursorWindowStart(conn, CHANGES_TABLE, (Date.now() - policy.cursorRetentionMs) / 1000)
    : null
  return {
    changes: await readOldestChangeExpiry(conn, policy),
    cursors: oldestCursor === null ? null : expiryOf(oldestCursor, policy.cursorRetentionMs),
  }
}

/**
 * Reads when the oldest change in a change log passes the retention window.
 *
 * @param conn - The connection to read through, in a database that holds a change log.
 * @param policy - The retention policy.
 * @returns The time as {@link ChangeLogExpiry} holds it.
 * @internal
 */
export async function readOldestChangeExpiry(
  conn: SQLiteConnection,
  policy: ChangeRetentionPolicy,
): Promise<number | null> {
  const oldest = await selectMinChangedAt(conn, CHANGES_TABLE)
  return oldest === null ? null : expiryOf(oldest, policy.retentionMs)
}

/**
 * Returns when something recorded now passes a retention window.
 *
 * @param windowMs - The window in milliseconds.
 * @returns The time in milliseconds since the Unix epoch, or `Infinity` when the window never ends.
 * @internal
 */
export function expiryFromNow(windowMs: number): number {
  const at = Date.now() + windowMs + EXPIRY_SLACK_MS
  return Number.isNaN(at) ? Number.POSITIVE_INFINITY : at
}

function expiryOf(recordedAtSeconds: number, windowMs: number): number {
  const at = recordedAtSeconds * 1000 + windowMs + EXPIRY_SLACK_MS
  const latest = expiryFromNow(windowMs)
  return at < latest ? at : latest
}

function lowerOf(seq: bigint, bound: bigint | null): bigint {
  return bound !== null && bound < seq ? bound : seq
}
