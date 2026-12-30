import type { SQLiteConnection } from '../driver/types.js'
import { COLUMN_VERSIONS_TABLE, INTERNAL_TABLE_PREFIX } from '../internal-tables.js'
import { IDENTIFIER_RE } from '../sync/validators.js'
import {
  deleteColumnVersionsOfColumn,
  selectColumnVersionExists,
  selectOrdinaryTableName,
  selectTableExists,
  selectUserTableNames,
  updateColumnVersionsColumnName,
  updateColumnVersionsTableName,
} from '../system-catalog/index.js'
import type { ChangeTracker } from './change-tracker.js'
import { movesOf, moveToNewNames, type RenamedTable, RenamedTables, tableStepOf } from './renamed-tables.js'
import { tableChangeOf } from './schema-statement.js'

interface MigrationTables {
  readonly captured: RenamedTables<string>
  readonly versioned: RenamedTables<string>
}

const tablesOfCapture = new WeakMap<ChangeTracker, MigrationTables>()

/**
 * Prepares `capture` to follow the tables that one migration or rollback step renames or rebuilds.
 *
 * @param capture - The tracker that covers the captured tables for the length of the migration.
 * @param conn - The writer connection inside the migration's transaction, before the first statement of the step.
 * @returns A promise that settles once {@link followMigrationStatement} can follow each statement.
 * @internal
 */
export async function beginMigrationRenames(capture: ChangeTracker, conn: SQLiteConnection): Promise<void> {
  const existing = new Set((await selectUserTableNames(conn, INTERNAL_TABLE_PREFIX)).map(table => table.toLowerCase()))
  const covered = new Map([...capture.watchedTables].map(table => [table.toLowerCase(), table]))
  tablesOfCapture.set(capture, {
    captured: new RenamedTables({ find: async table => covered.get(table.toLowerCase()) ?? null }, existing),
    versioned: new RenamedTables({
      find: async table => {
        if (!(await selectTableExists(conn, COLUMN_VERSIONS_TABLE))) return null
        const stored = covered.get(table.toLowerCase()) ?? table
        return (await selectColumnVersionExists(conn, stored)) ? stored : null
      },
      renameColumn: (stored, from, to) => updateColumnVersionsColumnName(conn, stored, from, to),
    }),
  })
}

/**
 * Keeps change capture on a table that one statement of a migration renames or rebuilds, and moves the versions of a
 * renamed column to its new name. A table that the migration creates under the name of a renamed table has change
 * capture as well.
 *
 * @param capture - The tracker from {@link beginMigrationRenames}.
 * @param conn - The writer connection inside the migration's transaction.
 * @param sql - The statement, once SQLite executes it.
 * @returns A promise that settles once `capture` covers the tables that the statement leaves.
 * @internal
 */
export async function followMigrationStatement(
  capture: ChangeTracker,
  conn: SQLiteConnection,
  sql: string,
): Promise<void> {
  const change = tableChangeOf(sql)
  const tables = tablesOfCapture.get(capture)
  if (change === null || tables === undefined) return
  const step = await tableStepOf(conn, change)
  if (step !== null) {
    await tables.captured.record(step)
    await tables.versioned.record(step)
    await coverCapturedTables(capture, conn, tables.captured)
    return
  }
  if (change.kind !== 'rename-column' && change.kind !== 'drop-column') return
  const table = await selectOrdinaryTableName(conn, change.table)
  if (table === null) return
  if (change.kind === 'rename-column') return tables.versioned.renameColumn(table, change.column, change.to)
  const stored = await tables.versioned.recordsAt(table)
  if (stored !== null) await deleteColumnVersionsOfColumn(conn, stored, change.column)
}

function capturedNames(tables: RenamedTables<string>): RenamedTable[] {
  return [...tables.tablesWithRecords(), ...tables.replacements()].map(({ name, records }) => ({
    from: records,
    to: name,
  }))
}

async function coverCapturedTables(
  capture: ChangeTracker,
  conn: SQLiteConnection,
  tables: RenamedTables<string>,
): Promise<void> {
  const captured = capturedNames(tables).map(table => table.to)
  const present = new Set(captured.map(table => table.toLowerCase()))
  for (const table of [...capture.watchedTables]) {
    if (tables.covers(table) && !present.has(table.toLowerCase())) await capture.stopCapturing(conn, table)
  }
  for (const table of captured) {
    if (IDENTIFIER_RE.test(table) && capture.watchedTableNamed(table) === undefined) {
      await capture.adoptTable(conn, table)
    }
  }
}

/**
 * Moves the column versions of every table that a migration renames to the table's new name, and has the database's
 * change tracker watch each of them under that name. Afterwards, `capture` can follow the next rollback step.
 *
 * @param capture - The tracker from {@link beginMigrationRenames}.
 * @param conn - The writer connection inside the migration's transaction, after the migration's last statement.
 * @param tracker - The database's change tracker, or `null` when this process watches nothing.
 * @returns The function that restores the watched tables of `tracker` when the transaction rolls back, or `null` when
 * they are the same.
 * @throws A `CDCError` when the migration leaves a captured table under a name that trigger SQL cannot hold.
 * @internal
 */
export async function settleMigrationRenames(
  capture: ChangeTracker,
  conn: SQLiteConnection,
  tracker: ChangeTracker | null,
): Promise<(() => void) | null> {
  const tables = tablesOfCapture.get(capture)
  if (tables === undefined) return null
  const captured = capturedNames(tables.captured)
  for (const { to } of captured) {
    if (capture.watchedTableNamed(to) === undefined) await capture.adoptTable(conn, to)
  }
  await moveToNewNames(movesOf(tables.versioned), (from, to) => updateColumnVersionsTableName(conn, from, to))
  await beginMigrationRenames(capture, conn)
  if (tracker === null) return null
  const watched = captured.filter(({ from }) => tracker.watchedTableNamed(from) !== undefined)
  if (watched.every(({ from, to }) => from === to)) return null
  const restore = tracker.restorePoint()
  try {
    for (const { from } of watched) await tracker.forgetDroppedTable(conn, from)
    for (const { to } of watched) await tracker.adoptTable(conn, to)
  } catch (error) {
    restore()
    throw error
  }
  return restore
}
