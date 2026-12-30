import { splitMigrationScript } from '../cdc/migration-statements.js'
import { moveToNewNames, RenamedTables } from '../cdc/renamed-tables.js'
import { tableChangeOf } from '../cdc/schema-statement.js'
import type { SQLiteConnection } from '../driver/types.js'
import { SirannonError } from '../errors.js'
import { EXPIRY_RULES_TABLE, MIGRATIONS_TABLE } from '../internal-tables.js'
import { isKeyword, type SqlToken, tokenizeSql } from '../live/sql-tokens.js'
import type { Migration } from '../migrations/types.js'
import { withoutLeadingComments } from '../sql-statement-start.js'
import {
  deleteExpiryRule,
  type ExpiryRuleRow,
  type ExpiryUnit,
  indexColumns,
  selectAppliedMigrations,
  selectExpiryRule,
  selectExpiryRules,
  selectOrdinaryTableName,
  selectTableExists,
  tableIndexList,
  tableInfoRows,
  updateExpiryRuleColumnName,
  updateExpiryRuleTableName,
  upsertExpiryRule,
} from '../system-catalog/index.js'
import { type ExpiryPragma, mayHoldSirannonPragma, readExpiryPragma } from './expiry-pragma.js'

const RULE_CHANGING_START_RE = /^(?:ALTER|DROP)\b/i

/**
 * Holds what one Sirannon pragma changed: the stored rule of a table, or the table alone when the pragma deleted its
 * rule.
 *
 * @internal
 */
export interface ExpiryRuleChange {
  table: string
  column?: string
  unit?: ExpiryUnit
}

/**
 * Stores or deletes the rule that a Sirannon pragma asks for, inside the caller's transaction.
 *
 * @param conn - The writer connection, inside the migration step's transaction.
 * @param pragma - The pragma.
 * @returns What the pragma changed.
 * @throws An `Error` when the table or the column is missing, when no non-partial index of the table starts with the
 * expiry column, or when a `sirannon_keep_rows` table holds no rule; the migration runner reports it with the step's
 * version.
 * @internal
 */
export async function applyExpiryPragma(conn: SQLiteConnection, pragma: ExpiryPragma): Promise<ExpiryRuleChange> {
  if (pragma.kind === 'keep') {
    const rule = await selectExpiryRule(conn, pragma.table)
    if (rule === null)
      throw new Error(`The table '${pragma.table}' holds no expiry rule for sirannon_keep_rows to delete`)
    await deleteExpiryRule(conn, rule.table)
    return { table: rule.table }
  }
  const table = await selectOrdinaryTableName(conn, pragma.table)
  if (table === null)
    throw new Error(`sirannon_expire_rows refers to the table '${pragma.table}', which does not exist`)
  const lower = pragma.column.toLowerCase()
  const column = (await tableInfoRows(conn, table)).find(row => row.name.toLowerCase() === lower)?.name
  if (column === undefined) {
    throw new Error(`sirannon_expire_rows refers to the column '${pragma.column}', which the table '${table}' lacks`)
  }
  if ((await expiryIndexNames(conn, table, column)).length === 0) {
    throw new Error(
      `sirannon_expire_rows needs a non-partial index of '${table}' that starts with '${column}'; create it before the pragma, as in CREATE INDEX ${table}_${column} ON ${table} (${column})`,
    )
  }
  const rule: ExpiryRuleRow = { table, column, unit: pragma.unit }
  await upsertExpiryRule(conn, rule)
  return rule
}

/**
 * Returns the non-partial indexes of a table whose first key column is the expiry column.
 *
 * @param conn - The connection whose schema holds the table.
 * @param table - The stored table name.
 * @param column - The expiry column.
 * @returns The index names.
 * @internal
 */
export async function expiryIndexNames(conn: SQLiteConnection, table: string, column: string): Promise<string[]> {
  const lower = column.toLowerCase()
  const names: string[] = []
  for (const index of await tableIndexList(conn, table)) {
    if (index.partial !== 0) continue
    const first = (await indexColumns(conn, index.name)).find(row => row.key === 1)
    if (first?.name?.toLowerCase() === lower) names.push(index.name)
  }
  return names
}

/**
 * Executes one statement and keeps the expiry rules in step with the schema change that it makes, inside the
 * caller's transaction: a renamed table or expiry column moves its rule, a dropped table deletes its rule, and a
 * `DROP INDEX` on the last index that a rule needs fails before SQLite executes it.
 *
 * @param conn - The writer connection, inside the transaction.
 * @param sql - The statement.
 * @param execute - Executes the statement.
 * @returns What `execute` returns.
 * @throws {@link SirannonError} with the code `EXPIRY_RULE_ERROR` for a `DROP INDEX` that a rule needs.
 * @internal
 */
export async function followExpiryRules<T>(conn: SQLiteConnection, sql: string, execute: () => Promise<T>): Promise<T> {
  const statement = withoutLeadingComments(sql)
  if (!RULE_CHANGING_START_RE.test(statement)) return execute()
  if (!(await selectTableExists(conn, EXPIRY_RULES_TABLE))) return execute()
  const change = tableChangeOf(statement)
  if (change === null) return execute()
  if (change.kind === 'drop-index') {
    await assertIndexDropAllowed(conn, tokenizeSql(statement))
    return execute()
  }
  if (change.kind === 'rename-table') {
    const from = await selectOrdinaryTableName(conn, change.table)
    const result = await execute()
    const to = await selectOrdinaryTableName(conn, change.to)
    if (from !== null && to !== null) await updateExpiryRuleTableName(conn, from, to)
    return result
  }
  if (change.kind === 'rename-column') {
    const result = await execute()
    const table = await selectOrdinaryTableName(conn, change.table)
    if (table !== null) await updateExpiryRuleColumnName(conn, table, change.column, change.to)
    return result
  }
  if (change.kind === 'drop-table') {
    const table = await selectOrdinaryTableName(conn, change.table)
    const result = await execute()
    if (table !== null && (await selectOrdinaryTableName(conn, table)) === null) await deleteExpiryRule(conn, table)
    return result
  }
  return execute()
}

async function assertIndexDropAllowed(conn: SQLiteConnection, tokens: readonly SqlToken[]): Promise<void> {
  let at = 2
  if (isKeyword(tokens[at], 'if') && isKeyword(tokens[at + 1], 'exists')) at += 2
  const qualified = tokens[at + 1]?.kind === 'punct' && tokens[at + 1].value === '.'
  const name = tokens[qualified ? at + 2 : at]
  if (name?.kind !== 'word') return
  const dropped = name.value.toLowerCase()
  for (const rule of await selectExpiryRules(conn)) {
    const names = await expiryIndexNames(conn, rule.table, rule.column)
    if (names.length === 1 && names[0].toLowerCase() === dropped) {
      throw new SirannonError(
        `The index '${name.value}' is the last index that the expiry rule of '${rule.table}' uses; remove the rule with PRAGMA sirannon_keep_rows = '${rule.table}' in a migration before you drop the index`,
        'EXPIRY_RULE_ERROR',
      )
    }
  }
}

/**
 * Checks that the database holds the rule of every table that the applied migrations of a set declare a rule for,
 * replaying their Sirannon pragmas in ascending version order, so that a database that a Sirannon release from before
 * row expiry migrated fails here.
 *
 * A table that the replay yields counts only while it and its expiry column exist, since a rename outside the
 * migrations moves the rule to a name that the replay never sees.
 *
 * @param conn - A connection to the database.
 * @param migrations - The migration set.
 * @returns A promise that settles once every rule is in place.
 * @throws {@link SirannonError} with the code `EXPIRY_RULE_ERROR` for the first table that lacks its rule.
 * @internal
 */
export async function assertExpiryRulesMatchHistory(
  conn: SQLiteConnection,
  migrations: readonly Migration[],
): Promise<void> {
  if (!Array.isArray(migrations) || !(await selectTableExists(conn, MIGRATIONS_TABLE))) return
  const applied = new Set((await selectAppliedMigrations(conn)).map(row => Number(row.version)))
  const expected = new Map<string, Extract<ExpiryPragma, { kind: 'expire' }> | null>()
  const ordered = migrations.filter(migration => applied.has(migration?.version))
  ordered.sort((a, b) => a.version - b.version)
  for (const migration of ordered) {
    if (typeof migration.up !== 'string' || !mayHoldSirannonPragma(migration.up)) continue
    for (const { tokens } of splitMigrationScript(migration.up)) {
      const read = readExpiryPragma(tokens)
      if (read === null || typeof read === 'string') continue
      expected.set(read.table.toLowerCase(), read.kind === 'expire' ? read : null)
    }
  }
  for (const rule of expected.values()) {
    if (rule === null || (await selectExpiryRule(conn, rule.table)) !== null) continue
    const table = await selectOrdinaryTableName(conn, rule.table)
    if (table === null) continue
    const lower = rule.column.toLowerCase()
    if (!(await tableInfoRows(conn, table)).some(row => row.name.toLowerCase() === lower)) continue
    throw new SirannonError(
      `The applied migrations declare an expiry rule on '${table}', which the database lacks, because a Sirannon release from before row expiry applied the migration; declare the rule again with PRAGMA sirannon_expire_rows in a new migration`,
      'EXPIRY_RULE_ERROR',
    )
  }
}

class ScriptExpiryRules {
  private tables = new RenamedTables()
  private dropped = new Set<string>()

  constructor(private readonly conn: SQLiteConnection) {}

  async execute(statement: string): Promise<void> {
    const change = tableChangeOf(statement)
    if (change?.kind === 'drop-index') await assertIndexDropAllowed(this.conn, tokenizeSql(statement))
    if (change?.kind === 'drop-table') this.dropped.add(this.tables.originalOf(change.table))
    await this.conn.exec(statement)
    if (change === null) return
    await this.tables.record(this.conn, change)
    if (change.kind !== 'rename-column') return
    await updateExpiryRuleColumnName(this.conn, this.tables.originalOf(change.table), change.column, change.to)
  }

  async settle(): Promise<void> {
    const { conn, tables, dropped } = this
    this.tables = new RenamedTables()
    this.dropped = new Set()
    const moves = await tables.moves(conn, async table => (await selectExpiryRule(conn, table)) !== null)
    await moveToNewNames(moves, (from, to) => updateExpiryRuleTableName(conn, from, to))
    for (const table of dropped) {
      if ((await selectOrdinaryTableName(conn, table)) === null) await deleteExpiryRule(conn, table)
    }
  }
}

/**
 * Executes a migration's SQL and applies its Sirannon pragmas in their place among its statements. Each expiry rule
 * follows its table and its column to their new names, and a table that the script rebuilds under the same name keeps
 * its rule. A script without a Sirannon pragma, on a database without expiry rules, reaches SQLite in one call.
 *
 * @param conn - The writer connection, inside the migration step's transaction.
 * @param sql - The migration's `up` or `down` SQL.
 * @param storesRules - Whether the registry has row expiry; without it, Sirannon applies each pragma without storing
 * or deleting a rule.
 * @param recordChange - Receives each rule change, for a primary that sends it to its replicas.
 * @returns A promise that settles once SQLite has executed the whole script.
 * @internal
 */
export async function executeMigrationScript(
  conn: SQLiteConnection,
  sql: string,
  storesRules: boolean,
  recordChange?: (change: ExpiryRuleChange) => Promise<void>,
): Promise<void> {
  if (!mayHoldSirannonPragma(sql) && !(await selectTableExists(conn, EXPIRY_RULES_TABLE))) return conn.exec(sql)
  const rules = new ScriptExpiryRules(conn)
  for (const statement of splitMigrationScript(sql)) {
    const pragma = readExpiryPragma(statement.tokens)
    if (pragma !== null && typeof pragma !== 'string') {
      if (!storesRules) continue
      await rules.settle()
      const change = await applyExpiryPragma(conn, pragma)
      await recordChange?.(change)
      continue
    }
    await rules.execute(statement.text)
  }
  await rules.settle()
}
