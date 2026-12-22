import type { SQLiteConnection } from '../driver/types.js'
import { META_TABLE } from '../internal-tables.js'
import { trustedStatement } from '../prepared-statements.js'

/**
 * Creates the key and value table that holds Sirannon's settings for a database, where the table is missing.
 *
 * @param conn - The writer connection.
 * @returns A promise that settles once the table exists.
 * @internal
 */
export async function ensureMetaTable(conn: SQLiteConnection): Promise<void> {
  await conn.exec(`CREATE TABLE IF NOT EXISTS "${META_TABLE}" (key TEXT PRIMARY KEY, value TEXT NOT NULL)`)
}

/**
 * Takes SQLite's write lock for the open transaction, and creates the key and value table where it is missing. The
 * transaction then waits for a write of another process here, up to the busy timeout. A transaction that reads first
 * fails at once on its first write while another process writes.
 *
 * @param conn - The writer connection, whose transaction has read nothing yet.
 * @returns A promise that settles once the transaction holds the lock and the table exists.
 * @internal
 */
export async function lockMetaTable(conn: SQLiteConnection): Promise<void> {
  const lock = await conn.prepare(`DELETE FROM "${META_TABLE}" WHERE 0`).catch(() => null)
  await (lock === null ? ensureMetaTable(conn) : lock.run())
}

/**
 * Returns the value stored under a key.
 *
 * @param conn - The connection to read the table through.
 * @param key - The key.
 * @returns The value, or `null` when the table holds no text value under the key.
 * @internal
 */
export async function selectMetaValue(conn: SQLiteConnection, key: string): Promise<string | null> {
  const stmt = await conn.prepare(`SELECT value FROM "${META_TABLE}" WHERE key = ?`)
  const row = (await stmt.get(key)) as { value?: unknown } | undefined
  const value = row?.value
  return typeof value === 'string' ? value : null
}

/**
 * Stores a value under a key that has none, and leaves a stored value unchanged.
 *
 * @param conn - The writer connection.
 * @param key - The key.
 * @param value - The value to store.
 * @returns A promise that settles once SQLite has written the row or found one in place.
 * @internal
 */
export async function insertMetaValueIfAbsent(conn: SQLiteConnection, key: string, value: string): Promise<void> {
  const stmt = await conn.prepare(`INSERT OR IGNORE INTO "${META_TABLE}" (key, value) VALUES (?, ?)`)
  await stmt.run(key, value)
}

/**
 * Deletes the value stored under a key.
 *
 * @param conn - The writer connection.
 * @param key - The key.
 * @returns A promise that settles once SQLite has deleted the row.
 * @internal
 */
export async function deleteMetaValue(conn: SQLiteConnection, key: string): Promise<void> {
  const stmt = await conn.prepare(`DELETE FROM "${META_TABLE}" WHERE key = ?`)
  await stmt.run(key)
}

/**
 * Holds the statement that stores a value under a key and replaces any value already there. It binds the key, then
 * the value.
 *
 * @internal
 */
export const UPSERT_META_VALUE_SQL = `INSERT INTO "${META_TABLE}" (key, value) VALUES (?, ?)
     ON CONFLICT(key) DO UPDATE SET value = excluded.value`

/**
 * Returns the statement that stores the change log's highest sequence under a key, as text, and replaces any value
 * already there. The statement binds the key, and it stores zero when the log is empty.
 *
 * @param changesTable - The change log table.
 * @returns The statement text.
 * @internal
 */
export function upsertMetaMaxChangeSeqSql(changesTable: string): string {
  return `INSERT INTO "${META_TABLE}" (key, value)
     VALUES (?, (SELECT CAST(COALESCE(MAX(seq), 0) AS TEXT) FROM "${changesTable}"))
     ON CONFLICT(key) DO UPDATE SET value = excluded.value`
}

/**
 * Returns the statement that stores a value under one key and the change log's highest sequence, as text, under a
 * second key, replacing any value already there, so that one statement records both.
 *
 * The statement binds the first key, its value, and the second key, in that order, and it stores zero for the
 * sequence when the log is empty.
 *
 * @param changesTable - The change log table.
 * @returns The statement text.
 * @internal
 */
export function upsertMetaValueAndMaxChangeSeqSql(changesTable: string): string {
  return `INSERT INTO "${META_TABLE}" (key, value)
     VALUES (?, ?), (?, (SELECT CAST(COALESCE(MAX(seq), 0) AS TEXT) FROM "${changesTable}"))
     ON CONFLICT(key) DO UPDATE SET value = excluded.value`
}

/**
 * Deletes every value apart from those stored under the keys that you keep.
 *
 * @param conn - The writer connection.
 * @param keptKeys - The keys whose values remain. With an empty list, the function deletes every value.
 * @returns A promise that settles once SQLite has deleted the rows.
 * @internal
 */
export async function deleteMetaValuesExcept(conn: SQLiteConnection, keptKeys: readonly string[]): Promise<void> {
  const kept = keptKeys.length === 0 ? '' : ` WHERE key NOT IN (${keptKeys.map(() => '?').join(', ')})`
  const stmt = await conn.prepare(`DELETE FROM "${META_TABLE}"${kept}`)
  await stmt.run(...keptKeys)
}

/**
 * Stores a value under a key and replaces any value already there.
 *
 * @param conn - The writer connection.
 * @param key - The key.
 * @param value - The value to store.
 * @returns A promise that settles once SQLite has written the row.
 * @internal
 */
export async function upsertMetaValue(conn: SQLiteConnection, key: string, value: string): Promise<void> {
  const stmt = await trustedStatement(conn, UPSERT_META_VALUE_SQL)
  await stmt.run(key, value)
}
