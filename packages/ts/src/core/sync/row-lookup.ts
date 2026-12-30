import type { SQLiteConnection } from '../driver/types.js'
import { keyBinding, type RowKey, rowKeyMatch } from './row-identity.js'
import { validateIdentifier } from './validators.js'

/**
 * Reads the row whose key matches the supplied row image.
 *
 * @param tx - The writer applying the change.
 * @param table - The table to search.
 * @param key - The primary key or rowid alias in the current schema.
 * @param sourceData - The image that supplies the key values.
 * @returns The stored row, or `undefined` when the key is incomplete or the row is absent.
 * @internal
 */
export async function findRowByPk(
  tx: SQLiteConnection,
  table: string,
  key: RowKey,
  sourceData: Record<string, unknown>,
): Promise<Record<string, unknown> | undefined> {
  const match = await rowKeyMatch(tx, key, table)
  const values: unknown[] = []

  for (const col of match.columns) {
    if (!validateIdentifier(col)) return undefined
    if (!(col in sourceData)) return undefined
    values.push(keyBinding(sourceData[col]))
  }

  if (values.length === 0) return undefined

  const stmt = await tx.prepare(`SELECT * FROM "${table}" WHERE ${match.predicate} LIMIT 1`)
  return stmt.get<Record<string, unknown>>(...values)
}
