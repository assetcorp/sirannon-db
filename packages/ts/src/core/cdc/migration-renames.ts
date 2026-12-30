import type { SQLiteConnection } from '../driver/types.js'
import { COLUMN_VERSIONS_TABLE } from '../internal-tables.js'
import {
  deleteColumnVersionsOfColumn,
  selectColumnVersionExists,
  selectOrdinaryTableName,
  selectTableExists,
  updateColumnVersionsColumnName,
  updateColumnVersionsTableName,
} from '../system-catalog/index.js'
import type { ChangeTracker } from './change-tracker.js'
import { movesOf, moveToNewNames, RenamedTables, tableStepOf } from './renamed-tables.js'
import { tableChangeOf } from './schema-statement.js'

interface MigrationTables {
  readonly captured: RenamedTables<string>
  readonly versioned: RenamedTables<string>
}

const tablesOfCapture = new WeakMap<ChangeTracker, MigrationTables>()

function migrationTablesOf(capture: ChangeTracker, conn: SQLiteConnection): MigrationTables {
  const known = tablesOfCapture.get(capture)
  if (known !== undefined) return known
  const covered = new Map([...capture.watchedTables].map(table => [table.toLowerCase(), table]))
  const tables: MigrationTables = {
    captured: new RenamedTables(async table => covered.get(table.toLowerCase()) ?? null),
    versioned: new RenamedTables(async table => {
      if (!(await selectTableExists(conn, COLUMN_VERSIONS_TABLE))) return null
      const stored = covered.get(table.toLowerCase()) ?? table
      return (await selectColumnVersionExists(conn, stored)) ? stored : null
    }),
  }
  tablesOfCapture.set(capture, tables)
  return tables
}

/**
 * Keeps change capture on a table that one statement of a migration renames or rebuilds, and moves the versions of a
 * renamed column to its new name.
 *
 * @param capture - The tracker that covers the captured tables for the length of the migration.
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
  if (change === null) return
  const tables = migrationTablesOf(capture, conn)
  const step = await tableStepOf(conn, change)
  if (step !== null) {
    await tables.captured.record(step)
    await tables.versioned.record(step)
    await coverCapturedTables(capture, conn, tables.captured)
    return
  }
  if (change.kind !== 'rename-column' && change.kind !== 'drop-column') return
  const table = await selectOrdinaryTableName(conn, change.table)
  const stored = table === null ? null : await tables.versioned.recordsAt(table)
  if (stored === null) return
  if (change.kind === 'drop-column') await deleteColumnVersionsOfColumn(conn, stored, change.column)
  else await updateColumnVersionsColumnName(conn, stored, change.column, change.to)
}

async function coverCapturedTables(
  capture: ChangeTracker,
  conn: SQLiteConnection,
  tables: RenamedTables<string>,
): Promise<void> {
  const captured = tables.tablesWithRecords().map(table => table.name)
  const present = new Set(captured.map(table => table.toLowerCase()))
  for (const table of [...capture.watchedTables]) {
    if (tables.covers(table) && !present.has(table.toLowerCase())) await capture.stopCapturing(conn, table)
  }
  for (const table of captured) {
    if (capture.watchedTableNamed(table) === undefined) await capture.adoptTable(conn, table)
  }
}

/**
 * Moves the column versions of every table that a migration renames to the table's new name, and has the database's
 * change tracker watch each of them under that name.
 *
 * @param capture - The tracker that covers the captured tables for the length of the migration.
 * @param conn - The writer connection inside the migration's transaction, after the migration's last statement.
 * @param tracker - The database's change tracker, or `null` when this process watches nothing.
 * @returns The function that restores the watched tables of `tracker` when the transaction rolls back, or `null` when
 * they are the same.
 * @internal
 */
export async function settleMigrationRenames(
  capture: ChangeTracker,
  conn: SQLiteConnection,
  tracker: ChangeTracker | null,
): Promise<(() => void) | null> {
  const tables = tablesOfCapture.get(capture)
  if (tables === undefined) return null
  tablesOfCapture.delete(capture)
  await moveToNewNames(movesOf(tables.versioned), (from, to) => updateColumnVersionsTableName(conn, from, to))
  if (tracker === null) return null
  const watched = movesOf(tables.captured).filter(({ from }) => tracker.watchedTableNamed(from) !== undefined)
  if (watched.length === 0) return null
  const restore = tracker.restorePoint()
  for (const { from } of watched) await tracker.forgetDroppedTable(conn, from)
  for (const { to } of watched) await tracker.adoptTable(conn, to)
  return restore
}
