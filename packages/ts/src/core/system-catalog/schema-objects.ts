import type { SQLiteConnection } from '../driver/types.js'

const RESERVED_NAME_PATTERNS = ['\\_sirannon%', 'sqlite\\_%'] as const

/**
 * Holds one view or trigger of the `main` schema with the statement that SQLite stores for it.
 *
 * @internal
 */
export interface SchemaRoutineRow {
  type: 'view' | 'trigger'
  name: string
  tbl_name: string
  sql: string
}

/**
 * Returns every trigger of the `main` schema that the application created, in the order in which SQLite stores them,
 * which is the order in which it loads and fires them.
 *
 * @param conn - The connection whose schema to read.
 * @returns The triggers, leaving out every trigger whose name or table carries a reserved prefix.
 * @internal
 */
export async function selectUserTriggers(conn: SQLiteConnection): Promise<SchemaRoutineRow[]> {
  return selectUserRoutines(conn, "type = 'trigger'")
}

/**
 * Returns every view and trigger of the `main` schema that the application created, views first, each kind in the
 * order in which SQLite stores it.
 *
 * @param conn - The connection whose schema to read.
 * @returns The views and the triggers, leaving out every one whose name or table carries a reserved prefix.
 * @internal
 */
export async function selectUserViewsAndTriggers(conn: SQLiteConnection): Promise<SchemaRoutineRow[]> {
  return selectUserRoutines(conn, "type IN ('view', 'trigger')", "type = 'trigger', ")
}

async function selectUserRoutines(
  conn: SQLiteConnection,
  typeFilter: string,
  typeOrder = '',
): Promise<SchemaRoutineRow[]> {
  const stmt = await conn.prepare(
    `SELECT type, name, tbl_name, sql FROM main.sqlite_schema
     WHERE ${typeFilter} AND sql IS NOT NULL
       AND name NOT LIKE ? ESCAPE '\\' AND name NOT LIKE ? ESCAPE '\\'
       AND tbl_name NOT LIKE ? ESCAPE '\\' AND tbl_name NOT LIKE ? ESCAPE '\\'
     ORDER BY ${typeOrder}rowid`,
  )
  return (await stmt.all(...RESERVED_NAME_PATTERNS, ...RESERVED_NAME_PATTERNS)) as SchemaRoutineRow[]
}

/**
 * Returns the schema version that SQLite raises on every change to the schema of the `main` database.
 *
 * @param conn - The connection whose schema to read.
 * @returns The version.
 * @internal
 */
export async function selectSchemaVersion(conn: SQLiteConnection): Promise<bigint> {
  const stmt = await conn.prepare('PRAGMA main.schema_version')
  const row = (await stmt.get()) as { schema_version?: number | bigint } | undefined
  return BigInt(row?.schema_version ?? 0)
}
