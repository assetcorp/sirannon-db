import type { SQLiteConnection } from '../driver/types.js'
import { MISSED_CAPTURE_TABLE } from '../internal-tables.js'

/**
 * Opens the writer's transactional count of the changes that capture accounts for.
 *
 * @param tx - The writer inside the replicated transaction.
 * @returns A promise that settles once the writer can count changes.
 * @internal
 */
export async function armMissedCapture(tx: SQLiteConnection): Promise<void> {
  const table = `temp."${MISSED_CAPTURE_TABLE}"`
  await tx.exec(
    `CREATE TEMP TABLE IF NOT EXISTS "${MISSED_CAPTURE_TABLE}" (id INTEGER PRIMARY KEY, accounted INTEGER) WITHOUT ROWID`,
  )
  await tx.exec(`INSERT INTO ${table} VALUES (1, 0) ON CONFLICT(id) DO UPDATE SET accounted = 0`)
}

/**
 * Returns the counter update for a capture trigger or an existing application trigger.
 *
 * @param recognised - Whether SQLite also counts the row write that fired this trigger.
 * @returns The statement that accounts for the trigger update and any recognised write.
 * @internal
 */
export function updateMissedCaptureSql(recognised: boolean): string {
  return `UPDATE "${MISSED_CAPTURE_TABLE}" SET accounted = accounted + ${recognised ? 2 : 1} WHERE id = 1 AND accounted IS NOT NULL;`
}

/**
 * Returns the counters for work inside the current statement.
 *
 * @param tx - The writer inside the replicated transaction.
 * @returns The connection-wide count, the transactional count, and the last statement's direct changes.
 * @internal
 */
export async function selectCaptureCounts(tx: SQLiteConnection) {
  const stmt = await tx.prepare(
    `SELECT CAST(total_changes() AS TEXT) AS total, CAST(accounted AS TEXT) AS accounted, CAST(changes() AS TEXT) AS direct FROM temp."${MISSED_CAPTURE_TABLE}" WHERE id = 1`,
  )
  const row = await stmt.get<{ total: string; accounted: string; direct: string }>()
  if (!row) throw new Error('The active write has no capture counter')
  return { total: BigInt(row.total), accounted: BigInt(row.accounted), direct: BigInt(row.direct) }
}

/**
 * Disarms the counter when the writer finishes the transaction.
 *
 * @param tx - The writer that armed the counter.
 * @internal
 */
export async function disarmMissedCapture(tx: SQLiteConnection): Promise<void> {
  await tx.exec(`UPDATE temp."${MISSED_CAPTURE_TABLE}" SET accounted = NULL WHERE id = 1`)
}
