import type { SQLiteConnection } from '../../core/driver/types.js'
import { checkChangeBytes, rowBytes } from '../../core/sync/change-bytes.js'
import { tableColumns } from '../../core/system-catalog/columns.js'

function quote(name: string) {
  return '"' + name.replaceAll('"', '""') + '"'
}

/** Calculates a bounded page size and checks every snapshot row near the node's size limit.
 * @param conn - The snapshot connection.
 * @param table - The table to copy.
 * @param limit - The largest encoded row that the group permits.
 * @param pageRows - The configured row limit.
 * @returns A row count whose page will fit below the byte limit, including one large admitted row.
 * @internal
 */
export async function snapshotPageRows(
  conn: SQLiteConnection,
  table: string,
  limit: number,
  pageRows: number,
): Promise<number> {
  const columns = [...(await tableColumns(conn, table))]
  const keyBytes = columns.reduce((total, col) => total + Buffer.byteLength(col) + 26, 32)
  const lengths = columns.map(col => `coalesce(length(CAST(${quote(col)} AS BLOB)),0)`)
  const size = balancedSum(lengths) + ' + ' + keyBytes
  const maximum = await (await conn.prepare(`SELECT max(${size}) AS bytes FROM ${quote(table)}`)).get<{
    bytes: number | null
  }>()
  const upper = Number(maximum?.bytes ?? 0)
  if (upper > limit) {
    const select = await conn.prepare(`SELECT * FROM ${quote(table)} WHERE (${size}) > ? LIMIT 1 OFFSET ?`)
    for (let offset = 0; ; offset++) {
      const row = await select.get<Record<string, unknown>>(limit, offset)
      if (!row) break
      checkChangeBytes(rowBytes(row), limit, table)
    }
  }
  return Math.max(1, Math.min(pageRows, Math.floor(Math.min(limit, 1024 * 1024) / Math.max(1, upper + 8))))
}
function balancedSum(parts: readonly string[]): string {
  if (parts.length < 2) return parts[0] ?? '0'
  const half = Math.floor(parts.length / 2)
  return '(' + balancedSum(parts.slice(0, half)) + '+' + balancedSum(parts.slice(half)) + ')'
}
