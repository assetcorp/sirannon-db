import { splitMigrationScript } from '../cdc/migration-statements.js'
import { RenamedTables, tableStepOf } from '../cdc/renamed-tables.js'
import { identifierOf, tableChangeOf } from '../cdc/schema-statement.js'
import type { SQLiteConnection } from '../driver/types.js'
import { SirannonError } from '../errors.js'
import { EXPIRY_RULES_TABLE, INTERNAL_TABLE_PREFIX, MIGRATIONS_TABLE } from '../internal-tables.js'
import { isKeyword, tokenizeSql } from '../live/sql-tokens.js'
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
  selectUserTableNames,
  tableIndexList,
  tableInfoRows,
  updateExpiryRuleColumnName,
  updateExpiryRuleTableName,
  upsertExpiryRule,
} from '../system-catalog/index.js'
import { type ExpiryPragma, mayHoldSirannonPragma, readExpiryPragma } from './expiry-pragma.js'

const RULE_CHANGING_START_RE = /^(?:ALTER|DROP)\b/i
const SCHEMA_START_RE = /^(?:CREATE|ALTER|DROP)\b/i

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
 * Receives each change to a stored expiry rule that one migration step makes.
 *
 * @internal
 */
export type RecordExpiryRuleChange = (change: ExpiryRuleChange) => Promise<void>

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
  const column = await storedColumnName(conn, table, pragma.column)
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
    await assertIndexDropAllowed(conn, droppedIndexName(statement), await selectExpiryRules(conn))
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

function droppedIndexName(statement: string): string | null {
  const tokens = tokenizeSql(statement)
  let at = 2
  if (isKeyword(tokens[at], 'if') && isKeyword(tokens[at + 1], 'exists')) at += 2
  const qualified = tokens[at + 1]?.kind === 'punct' && tokens[at + 1].value === '.'
  return identifierOf(tokens[qualified ? at + 2 : at])
}

function lastIndexError(index: string, table: string): SirannonError {
  return new SirannonError(
    `The index '${index}' is the last index that the expiry rule of '${table}' uses; remove the rule with PRAGMA sirannon_keep_rows = '${table}' in a migration before you drop the index`,
    'EXPIRY_RULE_ERROR',
  )
}

async function assertIndexDropAllowed(
  conn: SQLiteConnection,
  index: string | null,
  rules: readonly ExpiryRuleRow[],
): Promise<void> {
  if (index === null) return
  for (const rule of rules) {
    const names = await expiryIndexNames(conn, rule.table, rule.column)
    if (names.length === 1 && names[0].toLowerCase() === index.toLowerCase()) throw lastIndexError(index, rule.table)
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
    if ((await storedColumnName(conn, table, rule.column)) === undefined) continue
    throw new SirannonError(
      `The applied migrations declare an expiry rule on '${table}', which the database lacks, because a Sirannon release from before row expiry applied the migration; declare the rule again with PRAGMA sirannon_expire_rows in a new migration`,
      'EXPIRY_RULE_ERROR',
    )
  }
}

interface TableRule {
  column: string
  unit: ExpiryUnit
}

/**
 * Keeps the expiry rules of one migration step in step with the tables that the step rebuilds, so that a table that
 * the step copies into a new table under the same name keeps its rule.
 *
 * @internal
 */
export class MigrationExpiryRules {
  private readonly tables: RenamedTables<TableRule>
  private stored: readonly ExpiryRuleRow[] = []
  private indexDropsToCheck = new Map<TableRule, string>()

  private constructor(
    private readonly conn: SQLiteConnection,
    existing: ReadonlySet<string>,
  ) {
    const find = async (table: string): Promise<TableRule | null> => {
      const rule = this.stored.find(candidate => candidate.table.toLowerCase() === table.toLowerCase())
      return rule === undefined ? null : { column: rule.column, unit: rule.unit }
    }
    const renameColumn = (rule: TableRule, from: string, to: string): void => {
      if (rule.column.toLowerCase() === from.toLowerCase()) rule.column = to
    }
    this.tables = new RenamedTables({ find, renameColumn }, existing)
  }

  /**
   * Reads the tables that the database holds before the step.
   *
   * @param conn - The writer connection, inside the step's transaction.
   * @returns The rules of the step.
   */
  static async read(conn: SQLiteConnection): Promise<MigrationExpiryRules> {
    const existing = await selectUserTableNames(conn, INTERNAL_TABLE_PREFIX)
    return new MigrationExpiryRules(conn, new Set(existing.map(table => table.toLowerCase())))
  }

  /**
   * Returns a function that forgets every statement from this call on, for a step that rolls back to a savepoint.
   *
   * @returns The function that restores the rules.
   */
  restorePoint(): () => void {
    const restoreTables = this.tables.restorePoint(rule => {
      const { column } = rule
      return () => {
        rule.column = column
      }
    })
    const indexDrops = new Map(this.indexDropsToCheck)
    return () => {
      restoreTables()
      this.indexDropsToCheck = indexDrops
    }
  }

  /**
   * Returns what `execute` returns for one statement of the step.
   *
   * @param sql - The statement.
   * @param execute - Executes the statement.
   * @returns What `execute` returns.
   * @throws {@link SirannonError} with the code `EXPIRY_RULE_ERROR` for a `DROP INDEX` that a rule needs.
   */
  async follow<T>(sql: string, execute: () => Promise<T>): Promise<T> {
    const { conn, tables } = this
    const statement = withoutLeadingComments(sql)
    const change = SCHEMA_START_RE.test(statement) ? tableChangeOf(statement) : null
    if (change === null) return execute()
    this.stored = await selectExpiryRules(conn)
    const replaced = new Set(tables.replacements().map(table => table.records))
    const droppedIndex = change.kind === 'drop-index' ? droppedIndexName(statement) : null
    await assertIndexDropAllowed(conn, droppedIndex, this.presentRules(replaced))
    const result = await execute()
    if (droppedIndex !== null) for (const rule of replaced) this.indexDropsToCheck.set(rule, droppedIndex)
    const step = await tableStepOf(conn, change)
    if (step !== null) await tables.record(step)
    if (change.kind === 'rename-column') await tables.renameColumn(change.table, change.column, change.to)
    return result
  }

  private presentRules(replaced: ReadonlySet<TableRule>): ExpiryRuleRow[] {
    const { tables } = this
    const stored = this.stored.filter(rule => !tables.covers(rule.table))
    const moved = tables.tablesWithRecords().filter(({ records }) => !replaced.has(records))
    return [...stored, ...moved.map(({ name, records }) => ({ ...records, table: name }))]
  }

  /**
   * Applies a Sirannon pragma in its place among the step's statements.
   *
   * @param pragma - The pragma.
   * @param recordChange - Receives each rule change, for a primary that sends it to its replicas.
   * @returns A promise that settles once the rule is in place.
   */
  async apply(pragma: ExpiryPragma, recordChange?: RecordExpiryRuleChange): Promise<void> {
    await this.store(recordChange)
    const change = await applyExpiryPragma(this.conn, pragma)
    const { table, column, unit } = change
    this.tables.assign(table, column === undefined || unit === undefined ? null : { column, unit })
    await recordChange?.(change)
  }

  /**
   * Stores the rule of every table that the step renames or rebuilds under the table's present name, and deletes the
   * rule of every table that the step drops. Call it after the last statement of the step.
   *
   * @param recordChange - Receives each rule change, for a primary that sends it to its replicas.
   * @returns A promise that settles once the stored rules match the tables.
   * @throws {@link SirannonError} with the code `EXPIRY_RULE_ERROR` when the step drops the last index of a table that
   * it renames and replaces, and the renamed table and its rule both remain.
   */
  async settle(recordChange?: RecordExpiryRuleChange): Promise<void> {
    for (const { name, records, created } of this.tables.tablesWithRecords()) {
      const index = this.indexDropsToCheck.get(records)
      if (index === undefined || created) continue
      if ((await expiryIndexNames(this.conn, name, records.column)).length === 0) throw lastIndexError(index, name)
    }
    await this.store(recordChange)
  }

  private async store(recordChange?: RecordExpiryRuleChange): Promise<void> {
    const { conn, tables } = this
    const kept = new Map<string, ExpiryRuleRow>()
    for (const { name, records } of tables.tablesWithRecords()) {
      const table = await selectOrdinaryTableName(conn, name)
      const column = table === null ? undefined : await storedColumnName(conn, table, records.column)
      if (table !== null && column !== undefined) kept.set(table.toLowerCase(), { ...records, table, column })
    }
    for (const stored of await selectExpiryRules(conn)) {
      if (!tables.covers(stored.table)) continue
      const rule = kept.get(stored.table.toLowerCase())
      if (rule === undefined) {
        await deleteExpiryRule(conn, stored.table)
        await recordChange?.({ table: stored.table })
      } else if (rule.table === stored.table && rule.column === stored.column && rule.unit === stored.unit) {
        kept.delete(stored.table.toLowerCase())
      }
    }
    for (const rule of kept.values()) {
      await upsertExpiryRule(conn, rule)
      await recordChange?.(rule)
    }
  }
}

async function storedColumnName(conn: SQLiteConnection, table: string, column: string): Promise<string | undefined> {
  const lower = column.toLowerCase()
  return (await tableInfoRows(conn, table)).find(row => row.name.toLowerCase() === lower)?.name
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
 * @returns A promise that settles once SQLite executes the whole script.
 * @internal
 */
export async function executeMigrationScript(conn: SQLiteConnection, sql: string, storesRules: boolean): Promise<void> {
  if (!mayHoldSirannonPragma(sql) && !(await selectTableExists(conn, EXPIRY_RULES_TABLE))) return conn.exec(sql)
  const rules = await MigrationExpiryRules.read(conn)
  for (const { text, tokens } of splitMigrationScript(sql)) {
    const pragma = readExpiryPragma(tokens)
    if (pragma === null || typeof pragma === 'string') await rules.follow(text, () => conn.exec(text))
    else if (storesRules) await rules.apply(pragma)
  }
  await rules.settle()
}
