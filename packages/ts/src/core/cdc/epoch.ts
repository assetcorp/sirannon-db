import type { SQLiteConnection } from '../driver/types.js'
import { CDCError } from '../errors.js'
import { META_TABLE } from '../internal-tables.js'
import { randomHex } from '../random-hex.js'
import {
  ensureMetaTable,
  insertMetaValueIfAbsent,
  selectMetaValue,
  selectTableExists,
  upsertMetaValue,
} from '../system-catalog/index.js'

const EPOCH_KEY = 'cdc_epoch'

export async function ensureCdcEpoch(conn: SQLiteConnection): Promise<string> {
  await ensureMetaTable(conn)
  await insertMetaValueIfAbsent(conn, EPOCH_KEY, randomHex(16))

  return readCdcEpoch(conn)
}

/**
 * Returns the epoch of a database that can lack one.
 *
 * @param conn - The connection to read through.
 * @returns The epoch, or null when the database stores none.
 * @internal
 */
export async function findCdcEpoch(conn: SQLiteConnection): Promise<string | null> {
  return (await selectTableExists(conn, META_TABLE)) ? selectMetaValue(conn, EPOCH_KEY) : null
}

/**
 * Replaces the epoch of a database that has one, so that every cursor from the earlier change log leads to a resync.
 *
 * @param conn - The writer connection.
 * @returns A promise that settles after the commit of the new epoch.
 * @internal
 */
export async function renewCdcEpoch(conn: SQLiteConnection): Promise<void> {
  if ((await findCdcEpoch(conn)) !== null) await upsertMetaValue(conn, EPOCH_KEY, randomHex(16))
}

/**
 * Reads the epoch that the primary saved with the change log.
 * @param conn - A reader on the installed database.
 * @returns The epoch that identifies this log.
 * @internal
 */
export async function readCdcEpoch(conn: SQLiteConnection): Promise<string> {
  const value = await selectMetaValue(conn, EPOCH_KEY)
  if (value === null || value.length === 0) {
    throw new CDCError('Failed to read the CDC epoch identifier')
  }
  return value
}
