import type { SQLiteConnection } from '../driver/types.js'
import { trustedStatement } from '../prepared-statements.js'
import { escId } from '../sql-identifiers.js'

const RESERVED_NAME_PATTERNS = ['\\_sirannon%', 'sqlite\\_%'] as const

/**
 * Returns the name that the schema stores for an ordinary table whose name matches `table` in any ASCII letter case, or `null` when no ordinary table matches, so a view or a virtual table yields `null`.
 *
 * @param conn - The connection whose `main` schema holds the table.
 * @param table - The table name that the caller passed, in any letter case.
 * @returns The stored table name, or `null` when the schema holds no ordinary table of that name.
 * @internal
 */
export async function selectOrdinaryTableName(conn: SQLiteConnection, table: string): Promise<string | null> {
  const stmt = await trustedStatement(
    conn,
    `SELECT name AS name FROM sqlite_master
     WHERE type = 'table' AND name = ? COLLATE NOCASE AND sql NOT LIKE 'CREATE VIRTUAL TABLE%'`,
  )
  const row = (await stmt.get(table)) as { name?: unknown } | undefined
  return typeof row?.name === 'string' ? row.name : null
}

/**
 * Returns whether a table of the `main` schema is a `STRICT` table.
 *
 * @param conn - The connection whose `main` schema holds the table.
 * @param table - The table name, in any letter case.
 * @returns `true` for a `STRICT` table, and `false` for every other table and for a missing one.
 * @internal
 */
export async function selectTableIsStrict(conn: SQLiteConnection, table: string): Promise<boolean> {
  const stmt = await trustedStatement(
    conn,
    `SELECT strict AS strict FROM pragma_table_list WHERE schema = 'main' AND name = ? COLLATE NOCASE`,
  )
  const row = await stmt.get<{ strict: number | bigint }>(table)
  return Number(row?.strict ?? 0) === 1
}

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
  const stmt = await trustedStatement(
    conn,
    `SELECT type AS type, name AS name, tbl_name AS tbl_name, sql AS sql FROM main.sqlite_schema
     WHERE ${typeFilter} AND sql IS NOT NULL
       AND name NOT LIKE ? ESCAPE '\\' AND name NOT LIKE ? ESCAPE '\\'
       AND tbl_name NOT LIKE ? ESCAPE '\\' AND tbl_name NOT LIKE ? ESCAPE '\\'
     ORDER BY ${typeOrder}rowid`,
  )
  return (await stmt.all(...RESERVED_NAME_PATTERNS, ...RESERVED_NAME_PATTERNS)) as SchemaRoutineRow[]
}

/**
 * Holds the type and name of one table, view, or trigger in the `main` schema whose name starts with `_sirannon`.
 *
 * @internal
 */
export interface SirannonSchemaObject {
  type: 'table' | 'view' | 'trigger'
  name: string
}

/**
 * Returns every table, view, and trigger of the `main` schema whose name starts with `_sirannon`, with the tables last,
 * so that a caller can drop each trigger and each view before the tables that they read.
 *
 * @param conn - The connection whose schema to read.
 * @returns The triggers, the views, and the tables.
 * @internal
 */
export async function selectSirannonSchemaObjects(conn: SQLiteConnection): Promise<SirannonSchemaObject[]> {
  const stmt = await conn.prepare(
    `SELECT type AS type, name AS name FROM main.sqlite_schema
     WHERE type IN ('table', 'view', 'trigger') AND name LIKE ? ESCAPE '\\'
     ORDER BY type = 'table', type = 'view', rowid`,
  )
  return (await stmt.all(RESERVED_NAME_PATTERNS[0])) as SirannonSchemaObject[]
}

/**
 * Drops one table, view, or trigger of the `main` schema.
 *
 * @param conn - The writer connection.
 * @param object - The table, view, or trigger.
 * @returns A promise that settles once SQLite has dropped it.
 * @internal
 */
export async function dropSchemaObject(conn: SQLiteConnection, object: SirannonSchemaObject): Promise<void> {
  await conn.exec(`DROP ${object.type.toUpperCase()} IF EXISTS main."${escId(object.name)}"`)
}

/**
 * Returns the schema version that SQLite raises on every change to the schema of the `main` database.
 *
 * @param conn - The connection whose schema to read.
 * @returns The version.
 * @internal
 */
export async function selectSchemaVersion(conn: SQLiteConnection): Promise<bigint> {
  const stmt = await trustedStatement(conn, 'PRAGMA main.schema_version')
  const row = (await stmt.get()) as { schema_version?: number | bigint } | undefined
  return BigInt(row?.schema_version ?? 0)
}
