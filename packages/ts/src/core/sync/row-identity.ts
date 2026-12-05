import type { SQLiteConnection } from '../driver/types.js'
import { tablePkColumns } from '../system-catalog/sqlite-catalog.js'
import { canonicaliseForChecksum } from './canonicalise.js'
import { BatchValidationError } from './errors.js'
import type { ReplicationChange } from './types.js'

type Row = Record<string, unknown>

/**
 * Returns a table's declared key in the current transaction.
 *
 * @param tx - The connection applying the change.
 * @param table - The table to inspect.
 * @param keys - The keys read since the last schema change in this transaction.
 * @returns The key columns in order, or an empty array for an implicit rowid.
 * @internal
 */
export async function declaredKey(tx: SQLiteConnection, table: string, keys: Map<string, string[]>): Promise<string[]> {
  const cached = keys.get(table)
  if (cached) return cached
  const columns = await tablePkColumns(tx, table)
  keys.set(table, columns)
  return columns
}

/**
 * Returns the recorded identity of a row before a key update.
 *
 * @param tx - The connection applying the update.
 * @param columns - The declared key in schema order.
 * @param before - The old row.
 * @param after - The new row.
 * @param rowId - The identity recorded for the new row.
 * @returns The old identity, or the recorded identity when the key is unchanged.
 * @internal
 */
export async function previousRowId(
  tx: SQLiteConnection,
  columns: string[],
  before: Row | null,
  after: Row | null,
  rowId: string,
): Promise<string> {
  if (
    !before ||
    !after ||
    !columns.some(col => canonicaliseForChecksum(before[col]) !== canonicaliseForChecksum(after[col]))
  )
    return rowId
  const terms = columns.map(() => 'CAST(? AS TEXT)').join(" || '-' || ")
  const values = columns.map(col => {
    const value = before[col]
    return typeof value === 'number' && Number.isSafeInteger(value) ? BigInt(value) : value
  })
  const record = await (await tx.prepare(`SELECT ${terms} AS id`)).get<{ id: string | null }>(...values)
  return record?.id ?? rowId
}

/**
 * Returns the key values that identify the row before a change.
 *
 * @param change - The incoming row change.
 * @param columns - The declared primary key.
 * @returns The row image used for lookup, including the implicit rowid for a keyless table.
 * @internal
 */
export function lookupData(change: ReplicationChange, columns: string[]): Row {
  if (columns.length) return change.oldData ?? change.newData ?? {}
  if (!/^-?(?:0|[1-9]\d{0,18})$/.test(change.rowId)) throw new BatchValidationError('Invalid SQLite rowid')
  const rowid = BigInt(change.rowId)
  if (BigInt.asIntN(64, rowid) !== rowid)
    throw new BatchValidationError('SQLite rowid is outside the signed 64-bit range')
  return { rowid }
}
