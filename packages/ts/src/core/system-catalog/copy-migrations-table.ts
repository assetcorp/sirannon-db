import type { SQLiteConnection, SQLiteStatement } from '../driver/types.js'
import { COPY_MIGRATIONS_TABLE } from '../internal-tables.js'

/**
 * Creates the table that holds a replica's migration records during a copy.
 * @param conn - The replica writer.
 * @returns A promise that settles once the table exists.
 * @internal
 */
export async function ensureCopyMigrationsTable(conn: SQLiteConnection): Promise<void> {
  await conn.exec(
    `CREATE TABLE IF NOT EXISTS ${COPY_MIGRATIONS_TABLE} (version INTEGER PRIMARY KEY, name TEXT NOT NULL, checksum TEXT)`,
  )
}

/**
 * Clears records from a completed or interrupted copy.
 * @param conn - The replica writer.
 * @returns A promise that settles once the table is empty.
 * @internal
 */
export async function deleteCopyMigrations(conn: SQLiteConnection): Promise<void> {
  await conn.exec(`DELETE FROM ${COPY_MIGRATIONS_TABLE}`)
}

/**
 * Prepares an insert for each migration record in one copy page.
 * @param conn - The transaction that stages the page.
 * @returns The insert statement for version, name, and checksum.
 * @internal
 */
export function prepareInsertCopyMigration(conn: SQLiteConnection): Promise<SQLiteStatement> {
  return conn.prepare(`INSERT INTO ${COPY_MIGRATIONS_TABLE} (version, name, checksum) VALUES (?,?,?)`)
}
