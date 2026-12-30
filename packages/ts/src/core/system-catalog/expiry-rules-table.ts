import type { SQLiteConnection } from '../driver/types.js'
import { EXPIRY_RULES_TABLE } from '../internal-tables.js'
import { trustedStatement } from '../prepared-statements.js'
import { selectTableExists } from './sqlite-catalog.js'

/**
 * The unit of an expiry column's values, counted from the Unix epoch.
 *
 * @internal
 */
export type ExpiryUnit = 'seconds' | 'milliseconds'

/**
 * Holds one expiry rule: the table, the column that holds each row's expiry time, and that column's unit.
 *
 * @internal
 */
export interface ExpiryRuleRow {
  table: string
  column: string
  unit: ExpiryUnit
}

/**
 * Creates the table that holds the expiry rules, where the table is missing.
 *
 * @param conn - The writer connection.
 * @returns A promise that settles once the table exists.
 * @internal
 */
export async function ensureExpiryRulesTable(conn: SQLiteConnection): Promise<void> {
  await conn.exec(
    `CREATE TABLE IF NOT EXISTS "${EXPIRY_RULES_TABLE}" (
      table_name  TEXT PRIMARY KEY COLLATE NOCASE,
      column_name TEXT NOT NULL,
      unit        TEXT NOT NULL CHECK (unit IN ('seconds', 'milliseconds'))
    )`,
  )
}

/**
 * Returns every stored expiry rule, ordered by table name.
 *
 * @param conn - The connection to read the rules through.
 * @returns The rules, or none when the table is missing.
 * @internal
 */
export async function selectExpiryRules(conn: SQLiteConnection): Promise<ExpiryRuleRow[]> {
  if (!(await selectTableExists(conn, EXPIRY_RULES_TABLE))) return []
  const stmt = await trustedStatement(
    conn,
    `SELECT table_name AS "table", column_name AS "column", unit AS unit FROM "${EXPIRY_RULES_TABLE}" ORDER BY table_name`,
  )
  return (await stmt.all()) as ExpiryRuleRow[]
}

/**
 * Returns the stored rule of a table, matching the table name in any ASCII letter case.
 *
 * @param conn - The connection to read the rule through.
 * @param table - The table name.
 * @returns The rule, or `null` when the table holds none.
 * @internal
 */
export async function selectExpiryRule(conn: SQLiteConnection, table: string): Promise<ExpiryRuleRow | null> {
  if (!(await selectTableExists(conn, EXPIRY_RULES_TABLE))) return null
  const stmt = await trustedStatement(
    conn,
    `SELECT table_name AS "table", column_name AS "column", unit AS unit FROM "${EXPIRY_RULES_TABLE}" WHERE table_name = ?`,
  )
  return ((await stmt.get(table)) as ExpiryRuleRow | undefined) ?? null
}

/**
 * Stores the rule of a table in place of any earlier rule for that table.
 *
 * @param conn - The writer connection.
 * @param rule - The rule.
 * @returns A promise that settles once SQLite has written the rule.
 * @internal
 */
export async function upsertExpiryRule(conn: SQLiteConnection, rule: ExpiryRuleRow): Promise<void> {
  await ensureExpiryRulesTable(conn)
  const stmt = await trustedStatement(
    conn,
    `INSERT INTO "${EXPIRY_RULES_TABLE}" (table_name, column_name, unit) VALUES (?, ?, ?)
     ON CONFLICT(table_name) DO UPDATE SET table_name = excluded.table_name, column_name = excluded.column_name, unit = excluded.unit`,
  )
  await stmt.run(rule.table, rule.column, rule.unit)
}

/**
 * Deletes the rule of a table.
 *
 * @param conn - The writer connection.
 * @param table - The table name, matched in any ASCII letter case.
 * @returns Whether a rule existed.
 * @internal
 */
export async function deleteExpiryRule(conn: SQLiteConnection, table: string): Promise<boolean> {
  if (!(await selectTableExists(conn, EXPIRY_RULES_TABLE))) return false
  const stmt = await trustedStatement(conn, `DELETE FROM "${EXPIRY_RULES_TABLE}" WHERE table_name = ?`)
  const result = await stmt.run(table)
  return Number(result.changes) > 0
}

/**
 * Deletes every rule.
 *
 * @param conn - The writer connection.
 * @returns A promise that settles once SQLite has deleted the rules.
 * @internal
 */
export async function deleteExpiryRules(conn: SQLiteConnection): Promise<void> {
  if (!(await selectTableExists(conn, EXPIRY_RULES_TABLE))) return
  await (await trustedStatement(conn, `DELETE FROM "${EXPIRY_RULES_TABLE}"`)).run()
}

/**
 * Moves a table's rule to the table's new name, in place of any rule under that name.
 *
 * @param conn - The writer connection.
 * @param from - The table's old name.
 * @param to - The table's new name.
 * @returns A promise that settles once SQLite has updated the rule.
 * @internal
 */
export async function updateExpiryRuleTableName(conn: SQLiteConnection, from: string, to: string): Promise<void> {
  if (!(await selectTableExists(conn, EXPIRY_RULES_TABLE))) return
  const stmt = await trustedStatement(
    conn,
    `UPDATE OR REPLACE "${EXPIRY_RULES_TABLE}" SET table_name = ? WHERE table_name = ?`,
  )
  await stmt.run(to, from)
}

/**
 * Moves a table's rule to the expiry column's new name.
 *
 * @param conn - The writer connection.
 * @param table - The table name.
 * @param from - The column's old name, matched in any ASCII letter case.
 * @param to - The column's new name.
 * @returns A promise that settles once SQLite has updated the rule.
 * @internal
 */
export async function updateExpiryRuleColumnName(
  conn: SQLiteConnection,
  table: string,
  from: string,
  to: string,
): Promise<void> {
  if (!(await selectTableExists(conn, EXPIRY_RULES_TABLE))) return
  const stmt = await trustedStatement(
    conn,
    `UPDATE "${EXPIRY_RULES_TABLE}" SET column_name = ? WHERE table_name = ? AND column_name = ? COLLATE NOCASE`,
  )
  await stmt.run(to, table, from)
}
