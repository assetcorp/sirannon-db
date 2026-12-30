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
import { moveToNewNames, RenamedTables } from './renamed-tables.js'
import { tableChangeOf } from './schema-statement.js'

const renamesOfCapture = new WeakMap<ChangeTracker, RenamedTables>()

/**
 * Keeps change capture on a table that one statement of a migration renames, and moves the versions of a renamed
 * column to its new name.
 *
 * @param capture - The tracker that covers the captured tables for the length of the migration.
 * @param conn - The writer connection inside the migration's transaction.
 * @param sql - The statement, once SQLite executes it.
 * @returns A promise that settles once `capture` covers the renamed table.
 * @internal
 */
export async function followMigrationStatement(
  capture: ChangeTracker,
  conn: SQLiteConnection,
  sql: string,
): Promise<void> {
  const change = tableChangeOf(sql)
  if (change === null) return
  const renames = renamesOfCapture.get(capture) ?? new RenamedTables()
  renamesOfCapture.set(capture, renames)
  if (change.kind === 'rename-table') {
    const covered = capture.watchedTableNamed(change.table)
    const renamed = await renames.record(conn, { ...change, table: covered ?? change.table })
    if (renamed === null || covered === undefined) return
    if (covered.toLowerCase() === renamed.to.toLowerCase()) await capture.followRename(conn, covered, renamed.to)
    else await capture.adoptTable(conn, renamed.to)
    return
  }
  await renames.record(conn, change)
  if (change.kind !== 'rename-column' && change.kind !== 'drop-column') return
  if (!(await selectTableExists(conn, COLUMN_VERSIONS_TABLE))) return
  const table = await selectOrdinaryTableName(conn, change.table)
  if (table === null) return
  const original = renames.originalOf(table)
  if (change.kind === 'drop-column') await deleteColumnVersionsOfColumn(conn, original, change.column)
  else await updateColumnVersionsColumnName(conn, original, change.column, change.to)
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
  const renames = renamesOfCapture.get(capture)
  if (renames === undefined) return null
  renamesOfCapture.delete(capture)
  if (await selectTableExists(conn, COLUMN_VERSIONS_TABLE)) {
    const versioned = await renames.moves(conn, table => selectColumnVersionExists(conn, table))
    await moveToNewNames(versioned, (from, to) => updateColumnVersionsTableName(conn, from, to))
  }
  if (tracker === null) return null
  const watched = await renames.moves(conn, async table => tracker.watchedTableNamed(table) !== undefined)
  if (watched.length === 0) return null
  const restore = tracker.restorePoint()
  for (const { from } of watched) await tracker.forgetDroppedTable(conn, from)
  for (const { to } of watched) await tracker.adoptTable(conn, to)
  return restore
}
