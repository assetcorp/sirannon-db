import type { SQLiteConnection } from '../../driver/types.js'
import { ensureVersionTables, selectVersionLayout } from '../../system-catalog/index.js'
import { CompactColumnVersions } from './compact-column-versions.js'
import { EarlierColumnVersions } from './earlier-column-versions.js'
import type { ColumnVersions } from './types.js'

/**
 * Opens the versions of each column for one transaction, in the tables that the database holds.
 *
 * @param conn - The connection of the transaction.
 * @returns The versions, or `null` when the database holds no table of versions.
 * @internal
 */
export async function openColumnVersions(conn: SQLiteConnection): Promise<ColumnVersions | null> {
  const { compact, earlier } = await selectVersionLayout(conn)
  if (compact) return new CompactColumnVersions(conn, earlier)
  return earlier === null ? null : new EarlierColumnVersions(conn)
}

/**
 * Opens the versions of each column for one transaction, and creates the tables first when the database holds none.
 *
 * @param tx - The connection of the write transaction.
 * @returns The versions.
 * @internal
 */
export async function ensureColumnVersions(tx: SQLiteConnection): Promise<ColumnVersions> {
  const existing = await openColumnVersions(tx)
  if (existing !== null) return existing
  await ensureVersionTables(tx)
  return (await openColumnVersions(tx)) ?? new CompactColumnVersions(tx, null)
}
