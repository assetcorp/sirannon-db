import type { SQLiteConnection, SQLiteStatement } from '../driver/types.js'
import { COPY_MIGRATIONS_TABLE } from '../internal-tables.js'

export async function ensureCopyMigrationsTable(conn: SQLiteConnection): Promise<void> {
  await conn.exec(
    `CREATE TABLE IF NOT EXISTS ${COPY_MIGRATIONS_TABLE} (version INTEGER PRIMARY KEY, name TEXT NOT NULL, checksum TEXT)`,
  )
}

export async function deleteCopyMigrations(conn: SQLiteConnection): Promise<void> {
  await conn.exec(`DELETE FROM ${COPY_MIGRATIONS_TABLE}`)
}

export function prepareInsertCopyMigration(conn: SQLiteConnection): Promise<SQLiteStatement> {
  return conn.prepare(`INSERT INTO ${COPY_MIGRATIONS_TABLE} (version, name, checksum) VALUES (?,?,?)`)
}
