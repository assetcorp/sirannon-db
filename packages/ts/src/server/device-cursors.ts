import type { SQLiteConnection } from '../core/driver/types.js'
import { DEVICE_CURSORS_TABLE } from '../core/internal-tables.js'
import { selectDeviceCursorSeq, selectTableExists } from '../core/system-catalog/index.js'

export const WS_CLOSE_DEVICE_CURSOR_DROPPED = 4410

/**
 * The close reason that the server sends with close code 4410 once it has deleted the cursor of a subscribed device.
 *
 * @internal
 */
export const DEVICE_CURSOR_DROPPED_REASON = 'The server deleted this device cursor; resubscribe to resync'

/**
 * Returns the highest change-log sequence that a device has acknowledged, as the database stores it.
 *
 * @param conn - A connection to the database.
 * @param deviceId - The identifier of the device.
 * @returns That sequence, or `null` when the database stores no cursor for the device.
 * @internal
 */
export async function storedDeviceCursor(conn: SQLiteConnection, deviceId: string): Promise<bigint | null> {
  if (!(await selectTableExists(conn, DEVICE_CURSORS_TABLE))) return null
  return selectDeviceCursorSeq(conn, deviceId)
}
