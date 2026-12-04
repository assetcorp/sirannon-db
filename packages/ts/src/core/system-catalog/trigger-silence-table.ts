import type { SQLiteConnection } from '../driver/types.js'
import { TRIGGER_SILENCE_TABLE } from '../internal-tables.js'
import { trustedStatement } from '../prepared-statements.js'

const SILENCED_ROW = 1

/**
 * Creates the table whose one row silences every guarded trigger for the transaction that holds the row, where the
 * table is missing.
 *
 * @param conn - The writer connection.
 * @returns A promise that settles once the table exists.
 * @internal
 */
export async function ensureTriggerSilenceTable(conn: SQLiteConnection): Promise<void> {
  await conn.exec(
    `CREATE TABLE IF NOT EXISTS "${TRIGGER_SILENCE_TABLE}" (silenced INTEGER PRIMARY KEY CHECK (silenced = ${SILENCED_ROW}))`,
  )
}

/**
 * Writes the row that silences every guarded trigger until the caller deletes it or its transaction ends.
 *
 * @param conn - The writer connection, inside the transaction that applies changes.
 * @returns `true` when this call wrote the row, and `false` when an enclosing caller holds it already.
 * @internal
 */
export async function insertTriggerSilence(conn: SQLiteConnection): Promise<boolean> {
  const stmt = await trustedStatement(conn, `INSERT OR IGNORE INTO "${TRIGGER_SILENCE_TABLE}" (silenced) VALUES (?)`)
  const result = await stmt.run(SILENCED_ROW)
  return result.changes > 0
}

/**
 * Deletes the row that {@link insertTriggerSilence} wrote, so that guarded triggers run again on the connection.
 *
 * @param conn - The writer connection, inside the same transaction.
 * @returns A promise that settles once SQLite has deleted the row.
 * @internal
 */
export async function deleteTriggerSilence(conn: SQLiteConnection): Promise<void> {
  const stmt = await trustedStatement(conn, `DELETE FROM "${TRIGGER_SILENCE_TABLE}" WHERE silenced = ?`)
  await stmt.run(SILENCED_ROW)
}
