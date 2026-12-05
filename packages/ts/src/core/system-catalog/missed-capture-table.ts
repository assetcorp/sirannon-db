import type { SQLiteConnection } from '../driver/types.js'
import { MISSED_CAPTURE_TABLE } from '../internal-tables.js'

/**
 * Opens the connection-local marker for writes outside change capture.
 *
 * @param tx - The writer inside the replicated transaction.
 * @internal
 */
export async function ensureMissedCaptureTable(tx: SQLiteConnection): Promise<void> {
  await tx.exec(
    `CREATE TEMP TABLE IF NOT EXISTS "${MISSED_CAPTURE_TABLE}" (id INTEGER PRIMARY KEY, version INTEGER, missed INTEGER) WITHOUT ROWID`,
  )
}

/**
 * Returns the statement that records the first uncaptured row write in a transaction.
 *
 * @returns The marker update for the temporary trigger body.
 * @internal
 */
export function updateMissedCaptureSql(): string {
  return `UPDATE "${MISSED_CAPTURE_TABLE}" SET missed = 1 WHERE id = 1 AND missed = 0;`
}

/**
 * Reads and clears the marker before the writer releases the connection.
 *
 * @param tx - The writer inside the replicated transaction.
 * @returns Whether an uncaptured row write survived the statement and its savepoints.
 * @internal
 */
export async function takeMissedCapture(tx: SQLiteConnection): Promise<boolean> {
  const row = await (await tx.prepare(`SELECT missed FROM temp."${MISSED_CAPTURE_TABLE}" WHERE id = 1`)).get<{
    missed: number | bigint
  }>()
  await tx.exec(`UPDATE temp."${MISSED_CAPTURE_TABLE}" SET missed = NULL WHERE id = 1`)
  return Number(row?.missed) === 1
}

/**
 * Arms the marker and records the schema version for which the writer needs triggers.
 *
 * @param tx - The writer inside the replicated transaction.
 * @param version - The main database schema version.
 * @returns Whether the connection needs to refresh its triggers.
 * @internal
 */
export async function armMissedCapture(tx: SQLiteConnection, version: bigint): Promise<boolean> {
  const prior = await (await tx.prepare(`SELECT version FROM temp."${MISSED_CAPTURE_TABLE}" WHERE id = 1`)).get<{
    version: bigint | number
  }>()
  await (
    await tx.prepare(
      `INSERT INTO temp."${MISSED_CAPTURE_TABLE}" VALUES (1, ?, 0) ON CONFLICT(id) DO UPDATE SET version = excluded.version, missed = 0`,
    )
  ).run(version)
  return prior === undefined || BigInt(prior.version) !== version
}
