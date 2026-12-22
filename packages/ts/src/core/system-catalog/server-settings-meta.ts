import type { SQLiteConnection } from '../driver/types.js'
import { META_TABLE } from '../internal-tables.js'
import { selectMetaValue, upsertMetaValue } from './meta-table.js'
import { selectTableExists } from './sqlite-catalog.js'

const SERVER_SETTINGS_META_KEY = 'change_log_server_settings'
const UNSERVED_SINCE_META_KEY = 'change_log_unserved_since'

/**
 * Holds the change-log settings of the server that last served a database, as the file records them.
 *
 * @internal
 */
export interface StoredServerSettings {
  /** How long the server keeps a change, in milliseconds. */
  cdcRetention: number
  /** How long the server lets a device's cursor hold changes back, in milliseconds. */
  deviceCursorRetention: number
  /** How many changes one device can hold back, where zero sets no limit. */
  maxChangesHeldForDevice: number
  /** Whether any server of the database has ever accepted pushes from devices. */
  acceptsDeviceSync: boolean
}

/**
 * Returns the change-log settings of the server that last served a database.
 *
 * @param conn - The connection to read through.
 * @returns The settings, or `null` when the database holds none or the stored value is malformed.
 * @internal
 */
export async function selectServerSettings(conn: SQLiteConnection): Promise<StoredServerSettings | null> {
  if (!(await selectTableExists(conn, META_TABLE))) return null
  const raw = await selectMetaValue(conn, SERVER_SETTINGS_META_KEY)
  if (raw === null) return null
  try {
    const parsed: unknown = JSON.parse(raw)
    if (typeof parsed !== 'object' || parsed === null) return null
    const cdcRetention = numberFrom(Reflect.get(parsed, 'cdcRetention'))
    const deviceCursorRetention = numberFrom(Reflect.get(parsed, 'deviceCursorRetention'))
    const maxChangesHeldForDevice = numberFrom(Reflect.get(parsed, 'maxChangesHeldForDevice'))
    if (cdcRetention === null || deviceCursorRetention === null || maxChangesHeldForDevice === null) return null
    const acceptsDeviceSync = Reflect.get(parsed, 'acceptsDeviceSync') === true
    return { cdcRetention, deviceCursorRetention, maxChangesHeldForDevice, acceptsDeviceSync }
  } catch {
    return null
  }
}

/**
 * Stores the change-log settings of the server that serves a database. The function stores each number as text,
 * because a setting can be `Infinity`, which JSON cannot hold.
 *
 * @param conn - The connection of a transaction that has locked the key and value table.
 * @param settings - The settings, which replace any stored ones.
 * @returns A promise that settles once SQLite has written the settings.
 * @internal
 */
export async function upsertServerSettings(conn: SQLiteConnection, settings: StoredServerSettings): Promise<void> {
  await upsertMetaValue(
    conn,
    SERVER_SETTINGS_META_KEY,
    JSON.stringify({
      cdcRetention: String(settings.cdcRetention),
      deviceCursorRetention: String(settings.deviceCursorRetention),
      maxChangesHeldForDevice: String(settings.maxChangesHeldForDevice),
      acceptsDeviceSync: settings.acceptsDeviceSync,
    }),
  )
}

/**
 * Returns when a process first closed a database that held expired changes and that no server had served.
 *
 * @param conn - The connection to read through.
 * @returns The time in milliseconds since the Unix epoch, or `null` when the database holds none.
 * @internal
 */
export async function selectUnservedSince(conn: SQLiteConnection): Promise<number | null> {
  if (!(await selectTableExists(conn, META_TABLE))) return null
  return numberFrom(await selectMetaValue(conn, UNSERVED_SINCE_META_KEY))
}

/**
 * Stores when a process first closed a database that held expired changes and that no server had served.
 *
 * @param conn - The connection of a transaction that has locked the key and value table.
 * @param sinceMs - The time in milliseconds since the Unix epoch.
 * @returns A promise that settles once SQLite has written the time.
 * @internal
 */
export async function upsertUnservedSince(conn: SQLiteConnection, sinceMs: number): Promise<void> {
  await upsertMetaValue(conn, UNSERVED_SINCE_META_KEY, String(sinceMs))
}

function numberFrom(stored: unknown): number | null {
  if (typeof stored !== 'string' || stored === '') return null
  const value = Number(stored)
  return Number.isNaN(value) ? null : value
}
