import type { SQLiteConnection } from '../driver/types.js'

/**
 * Frees the pages that a connection holds in memory, so that its next reads take each page from the database file.
 *
 * @param conn - The connection.
 * @returns A promise that settles once SQLite frees the pages.
 * @internal
 */
export async function releaseCachedPages(conn: SQLiteConnection): Promise<void> {
  await conn.exec('PRAGMA shrink_memory')
}
