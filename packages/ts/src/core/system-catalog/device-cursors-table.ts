import type { SQLiteConnection } from '../driver/types.js'
import { DEVICE_CURSORS_TABLE } from '../internal-tables.js'
import { selectNewestChangeBefore } from './changes-retention.js'
import { selectMaxChangeSeq, seqFromColumn } from './changes-table.js'
import { assertSafeIdentifier } from './columns.js'

/**
 * Holds the highest change-log sequence that one device has acknowledged.
 *
 * @internal
 */
export interface DeviceCursorRow {
  deviceId: string
  ackedSeq: bigint
}

/**
 * Sets the limits past which the server deletes a device's cursor: a last acknowledgement before `idleCutoff`, more
 * than `maxChangesHeldForDevice` changes waiting for the device, or a waiting change recorded before
 * `changeAgeCutoff`. Both cutoffs are in seconds since the Unix epoch, and a `maxChangesHeldForDevice` of zero sets
 * no limit on the number of waiting changes.
 *
 * @internal
 */
export interface ExpiredDeviceCursorBounds {
  idleCutoff: number
  changeAgeCutoff: number
  maxChangesHeldForDevice: number
}

/**
 * Creates the table that holds each device's acknowledged sequence, where the table is missing.
 *
 * @param conn - The writer connection.
 * @returns A promise that settles once the table exists.
 * @internal
 */
export async function ensureDeviceCursorsTable(conn: SQLiteConnection): Promise<void> {
  await conn.exec(`
CREATE TABLE IF NOT EXISTS "${DEVICE_CURSORS_TABLE}" (
  device_id TEXT PRIMARY KEY,
  acked_seq INTEGER NOT NULL DEFAULT 0,
  updated_at REAL NOT NULL
)`)
}

/**
 * Records a device's acknowledgement, creating its cursor where none exists, and keeps the higher of the stored and
 * the acknowledged sequence.
 *
 * @param conn - The writer connection.
 * @param deviceId - The device.
 * @param ackedSeq - The sequence that the device acknowledged.
 * @param updatedAt - The time of the acknowledgement, in seconds since the Unix epoch.
 * @returns A promise that settles once SQLite has written the cursor.
 * @internal
 */
export async function upsertDeviceCursor(
  conn: SQLiteConnection,
  deviceId: string,
  ackedSeq: bigint,
  updatedAt: number,
): Promise<void> {
  const upsert = await prepareUpsertDeviceCursor(conn)
  await upsert(deviceId, ackedSeq, updatedAt)
}

/**
 * Prepares the statement of {@link upsertDeviceCursor} once, for a loop that stores many acknowledgements in one
 * transaction.
 *
 * @param conn - The writer connection.
 * @returns A function that records one acknowledgement as {@link upsertDeviceCursor} does.
 * @internal
 */
export async function prepareUpsertDeviceCursor(
  conn: SQLiteConnection,
): Promise<(deviceId: string, ackedSeq: bigint, updatedAt: number) => Promise<void>> {
  const stmt = await conn.prepare(
    `INSERT INTO "${DEVICE_CURSORS_TABLE}" (device_id, acked_seq, updated_at)
     VALUES (?, ?, ?)
     ON CONFLICT(device_id) DO UPDATE SET
       acked_seq = max("${DEVICE_CURSORS_TABLE}".acked_seq, excluded.acked_seq),
       updated_at = excluded.updated_at`,
  )
  return async (deviceId, ackedSeq, updatedAt) => {
    await stmt.run(deviceId, ackedSeq.toString(), updatedAt)
  }
}

/**
 * Records a device's acknowledgement on its existing cursor, and keeps the higher of the stored and the acknowledged
 * sequence.
 *
 * @param conn - The writer connection.
 * @param deviceId - The device.
 * @param ackedSeq - The sequence that the device acknowledged.
 * @param updatedAt - The time of the acknowledgement, in seconds since the Unix epoch.
 * @returns 1 when the device has a cursor, and 0 when the server has deleted it.
 * @internal
 */
export async function updateDeviceCursor(
  conn: SQLiteConnection,
  deviceId: string,
  ackedSeq: bigint,
  updatedAt: number,
): Promise<number> {
  const update = await prepareUpdateDeviceCursor(conn)
  return update(deviceId, ackedSeq, updatedAt)
}

/**
 * Prepares the statement of {@link updateDeviceCursor} once, for a loop that stores many acknowledgements in one
 * transaction.
 *
 * @param conn - The writer connection.
 * @returns A function that records one acknowledgement as {@link updateDeviceCursor} does, and returns 1 when the
 * device has a cursor and 0 when the server has deleted it.
 * @internal
 */
export async function prepareUpdateDeviceCursor(
  conn: SQLiteConnection,
): Promise<(deviceId: string, ackedSeq: bigint, updatedAt: number) => Promise<number>> {
  const stmt = await conn.prepare(
    `UPDATE "${DEVICE_CURSORS_TABLE}"
     SET acked_seq = max(acked_seq, CAST(? AS INTEGER)), updated_at = ?
     WHERE device_id = ?`,
  )
  return async (deviceId, ackedSeq, updatedAt) => {
    const result = await stmt.run(ackedSeq.toString(), updatedAt, deviceId)
    return result.changes
  }
}

/**
 * Returns the highest change-log sequence that a device has acknowledged.
 *
 * @param conn - The connection to read the table through.
 * @param deviceId - The device.
 * @returns That sequence, or `null` when the table holds no cursor for the device.
 * @internal
 */
export async function selectDeviceCursorSeq(conn: SQLiteConnection, deviceId: string): Promise<bigint | null> {
  const stmt = await conn.prepare(`SELECT acked_seq FROM "${DEVICE_CURSORS_TABLE}" WHERE device_id = ?`)
  const row = (await stmt.get(deviceId)) as { acked_seq?: unknown } | undefined
  return row === undefined ? null : seqFromColumn(row.acked_seq)
}

/**
 * Deletes the cursor of every device whose last acknowledgement came before a time.
 *
 * @param conn - The writer connection.
 * @param cutoff - The time, in seconds since the Unix epoch.
 * @returns The number of cursors deleted.
 * @internal
 */
export async function deleteDeviceCursorsUpdatedBefore(conn: SQLiteConnection, cutoff: number): Promise<number> {
  const stmt = await conn.prepare(`DELETE FROM "${DEVICE_CURSORS_TABLE}" WHERE updated_at < ?`)
  const result = await stmt.run(cutoff)
  return result.changes
}

/**
 * Deletes the cursor of every device that has passed one of the limits in `bounds`. A change waits for a device when
 * its sequence is above the device's acknowledged sequence and another node or device made it.
 *
 * The statement reads the changes that a device made itself only where the device is close to a limit, because one
 * device can fill the log with its own writes.
 *
 * @param conn - The writer connection.
 * @param changesTable - The change log table, which has to be a safe identifier.
 * @param bounds - The limits.
 * @returns The number of cursors deleted.
 * @internal
 */
export async function deleteExpiredDeviceCursors(
  conn: SQLiteConnection,
  changesTable: string,
  bounds: ExpiredDeviceCursorBounds,
): Promise<number> {
  assertSafeIdentifier(changesTable)

  const lastSeq = await selectMaxChangeSeq(conn, changesTable)
  const aged = await selectNewestChangeBefore(conn, changesTable, bounds.changeAgeCutoff)
  const stmt = await conn.prepare(
    `WITH bounds AS (
       SELECT ? AS idle_cutoff, ? AS most_held, CAST(? AS INTEGER) AS last_seq,
              CAST(? AS INTEGER) AS aged_seq, ? AS age_cutoff
     )
     DELETE FROM "${DEVICE_CURSORS_TABLE}"
     WHERE updated_at < (SELECT idle_cutoff FROM bounds)
        OR EXISTS (
             SELECT 1 FROM bounds
             WHERE most_held > 0
               AND last_seq - "${DEVICE_CURSORS_TABLE}".acked_seq > most_held
               AND last_seq - "${DEVICE_CURSORS_TABLE}".acked_seq - (
                     SELECT COUNT(*) FROM "${changesTable}" AS written
                     WHERE written.node_id = "${DEVICE_CURSORS_TABLE}".device_id
                       AND written.seq > "${DEVICE_CURSORS_TABLE}".acked_seq
                   ) > most_held
               AND (
                     SELECT 1 FROM "${changesTable}" AS held
                     WHERE held.seq > "${DEVICE_CURSORS_TABLE}".acked_seq
                       AND held.node_id != "${DEVICE_CURSORS_TABLE}".device_id
                     LIMIT 1 OFFSET (SELECT most_held FROM bounds)
                   ) IS NOT NULL
           )
        OR EXISTS (
             SELECT 1 FROM "${changesTable}" AS waiting
             WHERE waiting.seq > "${DEVICE_CURSORS_TABLE}".acked_seq
               AND waiting.seq <= (SELECT aged_seq FROM bounds)
               AND waiting.node_id != "${DEVICE_CURSORS_TABLE}".device_id
               AND waiting.changed_at < (SELECT age_cutoff FROM bounds)
           )`,
  )
  const result = await stmt.run(
    bounds.idleCutoff,
    bounds.maxChangesHeldForDevice,
    lastSeq.toString(),
    (aged?.seq ?? 0n).toString(),
    bounds.changeAgeCutoff,
  )
  return result.changes
}

/**
 * Returns the earliest moment from which a device cursor's retention window runs: the oldest of each cursor's last
 * acknowledgement and of the recording time of the oldest change that waits for that device. The database prunes again
 * once that moment plus the window has passed, because {@link deleteExpiredDeviceCursors} then drops the cursor.
 *
 * A device can fill the log with changes that it made itself, which never wait for it, so the function first takes the
 * recording time of the oldest change of any origin, and looks for the first change that waits only when that time is
 * at or before `cutoff`.
 *
 * @param conn - The connection to read the tables through.
 * @param changesTable - The change log table, which has to be a safe identifier.
 * @param cutoff - The time from which a window has passed, in seconds since the Unix epoch.
 * @returns The time in seconds since the Unix epoch, or an earlier one after `cutoff`, or `null` when no device has a
 * cursor.
 * @internal
 */
export async function selectMinDeviceCursorWindowStart(
  conn: SQLiteConnection,
  changesTable: string,
  cutoff: number,
): Promise<number | null> {
  assertSafeIdentifier(changesTable)

  const earliest = await selectMinCursorTime(
    conn,
    `SELECT later.changed_at FROM "${changesTable}" AS later
     WHERE later.seq > cursors.acked_seq ORDER BY later.seq LIMIT 1`,
  )
  if (earliest === null || earliest > cutoff) return earliest
  return selectMinCursorTime(
    conn,
    `SELECT waiting.changed_at FROM "${changesTable}" AS waiting
     WHERE waiting.seq > cursors.acked_seq AND waiting.node_id != cursors.device_id ORDER BY waiting.seq LIMIT 1`,
  )
}

async function selectMinCursorTime(conn: SQLiteConnection, oldestChangeSql: string): Promise<number | null> {
  const stmt = await conn.prepare(
    `SELECT MIN(MIN(cursors.updated_at, COALESCE((${oldestChangeSql}), cursors.updated_at))) AS window_start
     FROM "${DEVICE_CURSORS_TABLE}" AS cursors`,
  )
  const row = (await stmt.get()) as { window_start?: unknown } | undefined
  const windowStart = row?.window_start
  return windowStart === undefined || windowStart === null ? null : Number(windowStart)
}

/**
 * Returns how much of the oldest part of the change log no device waits for: the sequence just below the first change,
 * at or below a sequence, that waits for a device.
 *
 * @param conn - The connection to read the tables through.
 * @param changesTable - The change log table, which has to be a safe identifier.
 * @param throughSeq - The highest sequence that the caller would delete. The statement reads no change above it, so
 * that its cost depends on the size of the caller's range, however many changes the log holds.
 * @returns That sequence, or `throughSeq` when no change up to it waits for a device.
 * @internal
 */
export async function selectMinDeviceCursorBoundary(
  conn: SQLiteConnection,
  changesTable: string,
  throughSeq: bigint,
): Promise<bigint> {
  assertSafeIdentifier(changesTable)

  const stmt = await conn.prepare(
    `SELECT MIN(
              (SELECT waiting.seq FROM "${changesTable}" AS waiting
               WHERE waiting.seq > cursors.acked_seq AND waiting.seq <= ? AND waiting.node_id != cursors.device_id
               ORDER BY waiting.seq LIMIT 1)
            ) AS first_waiting
     FROM "${DEVICE_CURSORS_TABLE}" AS cursors
     WHERE cursors.acked_seq < ?`,
  )
  const through = throughSeq.toString()
  const row = (await stmt.get(through, through)) as { first_waiting?: unknown } | undefined
  return row?.first_waiting === undefined || row.first_waiting === null
    ? throughSeq
    : seqFromColumn(row.first_waiting) - 1n
}

/**
 * Returns every device cursor.
 *
 * @param conn - The connection to read the table through.
 * @returns One row per device, in no set order.
 * @internal
 */
export async function selectDeviceCursors(conn: SQLiteConnection): Promise<DeviceCursorRow[]> {
  const stmt = await conn.prepare(`SELECT device_id, acked_seq FROM "${DEVICE_CURSORS_TABLE}"`)
  const rows = (await stmt.all()) as Array<{ device_id: string; acked_seq: number | bigint | string }>
  return rows.map(row => ({ deviceId: row.device_id, ackedSeq: BigInt(row.acked_seq) }))
}
