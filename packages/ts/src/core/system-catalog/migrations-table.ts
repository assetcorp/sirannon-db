import type { SQLiteConnection } from '../driver/types.js'
import { COPY_MIGRATIONS_TABLE, MIGRATIONS_TABLE } from '../internal-tables.js'
import { ensureColumn, tableColumns } from './columns.js'

const CREATE_MIGRATIONS_TABLE = `
  CREATE TABLE IF NOT EXISTS ${MIGRATIONS_TABLE} (
    version INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    applied_at REAL NOT NULL DEFAULT (unixepoch('subsec')),
    checksum TEXT
  )
`

type PreparedStatement = Awaited<ReturnType<SQLiteConnection['prepare']>>

/**
 * Describes one migration that a database has applied, as the migrations table records it.
 *
 * @public
 */
export interface AppliedMigrationRow {
  /** The migration's version number. */
  version: number
  /** The migration's name. */
  name: string
  /** The hash of the migration's `up` SQL, or `null` when a function applied the migration or the row predates checksums. */
  checksum: string | null
}

export interface MigrationEntryRow {
  version: number
  name: string
}

export async function ensureMigrationsTable(conn: SQLiteConnection): Promise<void> {
  await conn.exec(CREATE_MIGRATIONS_TABLE)
  await ensureColumn(conn, MIGRATIONS_TABLE, 'checksum', 'TEXT')
}

export async function selectAppliedMigrations(conn: SQLiteConnection): Promise<AppliedMigrationRow[]> {
  const stmt = await conn.prepare(`SELECT version, name, checksum FROM ${MIGRATIONS_TABLE} ORDER BY version`)
  return (await stmt.all()) as AppliedMigrationRow[]
}

export async function replaceMigrationHistory(
  conn: SQLiteConnection,
  rows: readonly AppliedMigrationRow[],
): Promise<void> {
  await ensureMigrationsTable(conn)
  await conn.transaction(async tx => {
    await tx.exec(`DELETE FROM ${MIGRATIONS_TABLE}`)
    const insert = await tx.prepare(`INSERT INTO ${MIGRATIONS_TABLE} (version, name, checksum) VALUES (?, ?, ?)`)
    for (const row of rows) {
      await insert.run(row.version, row.name, row.checksum)
    }
  })
}

/**
 * Reads the source's migration records in version order with a bound on each read.
 * @param conn - The connection holding the source snapshot.
 * @param rowsPerRead - The largest number of rows to read together.
 * @param byteLimit - The largest encoded row that the group accepts.
 * @returns The migration history without the local application times.
 * @internal
 */
export async function* selectMigrationCopyRows(
  conn: SQLiteConnection,
  rowsPerRead: number,
  byteLimit: number,
): AsyncGenerator<AppliedMigrationRow> {
  const columns = await tableColumns(conn, MIGRATIONS_TABLE)
  if (columns.size === 0) return
  const checksum = columns.has('checksum') ? 'checksum' : 'NULL'
  const maximum = await (
    await conn.prepare(
      `SELECT max(length(CAST(name AS BLOB)) + coalesce(length(CAST(${checksum} AS BLOB)),0)) AS bytes FROM ${MIGRATIONS_TABLE}`,
    )
  ).get<{ bytes: number | null }>()
  const pageSize = Math.max(1, Math.min(rowsPerRead, Math.floor(byteLimit / (96 + Number(maximum?.bytes ?? 0)))))
  const stmt = await conn.prepare(
    `SELECT version, name, ${checksum} AS checksum FROM ${MIGRATIONS_TABLE} WHERE version > ? ORDER BY version LIMIT ?`,
  )
  let version = 0
  for (;;) {
    const rows = await stmt.all<AppliedMigrationRow>(version, pageSize)
    for (const row of rows) {
      version = row.version
      yield row
    }
    if (rows.length < pageSize) return
  }
}

/**
 * Replaces the applied history with the rows of the verified copy.
 * @param conn - The transaction that records the completed copy.
 * @returns A promise that settles once the transaction has the copied history.
 * @internal
 */
export async function installCopiedMigrations(conn: SQLiteConnection): Promise<void> {
  await ensureMigrationsTable(conn)
  await conn.exec(`DELETE FROM ${MIGRATIONS_TABLE}`)
  await conn.exec(
    `INSERT INTO ${MIGRATIONS_TABLE} (version, name, checksum) SELECT version, name, checksum FROM ${COPY_MIGRATIONS_TABLE}`,
  )
}

export async function selectAppliedMigrationsNewestFirst(conn: SQLiteConnection): Promise<MigrationEntryRow[]> {
  const stmt = await conn.prepare(`SELECT version, name FROM ${MIGRATIONS_TABLE} ORDER BY version DESC`)
  return (await stmt.all()) as MigrationEntryRow[]
}

export function prepareInsertMigration(conn: SQLiteConnection): Promise<PreparedStatement> {
  return conn.prepare(`INSERT INTO ${MIGRATIONS_TABLE} (version, name, checksum) VALUES (?, ?, ?)`)
}

export function prepareUpdateMigrationChecksum(conn: SQLiteConnection): Promise<PreparedStatement> {
  return conn.prepare(`UPDATE ${MIGRATIONS_TABLE} SET checksum = ? WHERE version = ?`)
}

export function prepareDeleteMigration(conn: SQLiteConnection): Promise<PreparedStatement> {
  return conn.prepare(`DELETE FROM ${MIGRATIONS_TABLE} WHERE version = ?`)
}

export function highestMigrationVersion(rows: readonly { version: number }[]): number {
  let highest = 0
  for (const row of rows) {
    if (row.version > highest) highest = row.version
  }
  return highest
}
