import type { SQLiteConnection } from '../driver/types.js'
import { trustedStatement } from '../prepared-statements.js'

const ROWS_PER_BATCH = 256

/**
 * Executes one write statement for each set of values, through the driver's batch call where it has one.
 *
 * @param conn - The writer connection.
 * @param sql - The statement.
 * @param rows - The values to bind for each execution.
 * @returns A promise that settles once SQLite has executed the statement for the last set of values.
 * @internal
 */
export async function runForEach(conn: SQLiteConnection, sql: string, rows: readonly unknown[][]): Promise<void> {
  if (conn.runBatchSummary && rows.length > 1) {
    for (let from = 0; from < rows.length; from += ROWS_PER_BATCH) {
      await conn.runBatchSummary(sql, rows.slice(from, from + ROWS_PER_BATCH))
    }
    return
  }
  if (rows.length === 0) return
  const statement = await trustedStatement(conn, sql)
  for (const row of rows) await statement.run(...row)
}
