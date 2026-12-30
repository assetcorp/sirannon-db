import type { SQLiteConnection } from '../driver/types.js'
import { type CaptureTriggerRow, ensureChangesTable, ensureReplacedRowsTable } from '../system-catalog/index.js'
import { readCaptureShape } from './capture-shape.js'
import { dropCdcTriggers, installCdcTriggers, TEXT_AS_STRING_INSERT_END } from './trigger-sql.js'

/**
 * Returns the tables whose change-capture triggers come from a version of Sirannon that records the TEXT of a SQLite
 * JSON function as JSON.
 *
 * @param triggers - The insert trigger of each captured table.
 * @returns The stored table names.
 * @internal
 */
export function tablesWithEarlierTriggers(triggers: readonly CaptureTriggerRow[]): string[] {
  return triggers
    .filter(trigger => !trigger.sql.trimEnd().endsWith(TEXT_AS_STRING_INSERT_END))
    .map(trigger => trigger.tbl_name)
}

/**
 * Replaces the change-capture triggers of each table with the triggers of this version.
 *
 * @param tx - The writer connection, inside the caller's transaction.
 * @param changesTable - The change log that the triggers write to.
 * @param tables - The stored names of the captured tables.
 * @returns A promise that settles once every table has the triggers of this version.
 * @internal
 */
export async function replaceEarlierTriggers(
  tx: SQLiteConnection,
  changesTable: string,
  tables: readonly string[],
): Promise<void> {
  if (tables.length === 0) return
  await ensureChangesTable(tx, changesTable)
  await ensureReplacedRowsTable(tx)
  for (const table of tables) {
    const shape = await readCaptureShape(tx, table)
    await dropCdcTriggers(tx, table)
    await installCdcTriggers(tx, changesTable, table, shape)
  }
}
