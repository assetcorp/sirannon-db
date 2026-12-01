import type { SQLiteConnection } from '../driver/types.js'
import { CDCError, ForbiddenSqlError } from '../errors.js'
import { isReservedIdentifier } from '../internal-tables.js'
import { selectOrdinaryTableName } from '../system-catalog/index.js'
import { assertCaptureIdentifier, type CaptureShape, readCaptureShape } from './capture-shape.js'
import { triggerMixedByWatchChange } from './trigger-guards.js'
import { cdcTriggersMatch, dropCdcTriggers, installCdcTriggers } from './trigger-sql.js'

/** Installs capture for one table inside the caller's transaction.
 * @param conn - The writer inside the transaction.
 * @param changes - The change log table.
 * @param requested - The table to capture.
 * @returns The stored table name and its columns.
 * @internal
 */
export async function watchTableInTransaction(
  conn: SQLiteConnection,
  changes: string,
  requested: string,
): Promise<{ table: string; shape: CaptureShape }> {
  assertCaptureIdentifier(requested, 'table name')
  if (isReservedIdentifier(requested))
    throw new ForbiddenSqlError(`Table '${requested}' is reserved for Sirannon and cannot be watched`)
  const table = await selectOrdinaryTableName(conn, requested)
  if (table === null) throw new CDCError(`Table '${requested}' does not exist or is not an ordinary table`)
  assertCaptureIdentifier(table, 'table name')
  const shape = await readCaptureShape(conn, table)
  if (!shape.columns.length) throw new CDCError(`Table '${table}' does not exist or has no columns`)
  for (const column of shape.columns) assertCaptureIdentifier(column, `column name in table '${table}'`)
  const mixed = await triggerMixedByWatchChange(conn, changes, table, true)
  if (mixed !== null) throw new CDCError(mixed)
  if (!(await cdcTriggersMatch(conn, changes, table, shape))) {
    await dropCdcTriggers(conn, table)
    await installCdcTriggers(conn, changes, table, shape)
  }
  return { table, shape }
}
