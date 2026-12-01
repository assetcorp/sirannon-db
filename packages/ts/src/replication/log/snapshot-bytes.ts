import type { SQLiteConnection } from '../../core/driver/types.js'
import { checkChangeBytes, rowBytes } from '../../core/sync/change-bytes.js'
import { tableColumnsWithGenerated, tablePkColumns } from '../../core/system-catalog/sqlite-catalog.js'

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
  const columns = (await tableColumnsWithGenerated(conn, table)).filter(col => col.hidden !== 1).map(col => col.name)
  const keys = await tablePkColumns(conn, table)
  const implicit = keys.length === 0
  if (implicit && !columns.includes('rowid')) columns.push('rowid')
  const keyBytes = columns.reduce((total, col) => total + Buffer.byteLength(col) + 26, 32)
  const lengths = columns.map(col => `coalesce(length(CAST(${quote(col)} AS BLOB)),0)`)
  const size = balancedSum(lengths) + ' + ' + keyBytes
  const maximum = await (await conn.prepare(`SELECT max(${size}) AS bytes FROM ${quote(table)}`)).get<{
    bytes: number | null
  }>()
  const upper = Number(maximum?.bytes ?? 0)
  if (upper > limit) {
    const primaryKey = implicit ? ['rowid'] : keys
    const order = primaryKey.map(quote).join(', ')
    const projection = implicit ? 'rowid, *' : '*'
    const query = `SELECT ${projection} FROM ${quote(table)} WHERE (${size}) > ?`
    const first = await conn.prepare(`${query} ORDER BY ${order} LIMIT 1`)
    const following = await conn.prepare(
      `${query} AND (${order}) > (${primaryKey.map(() => '?').join(',')}) ORDER BY ${order} LIMIT 1`,
    )
    let row = await first.get<Record<string, unknown>>(limit)
    while (row) {
      checkChangeBytes(rowBytes(row), limit, table)
      const values = primaryKey.map(key => row?.[key])
      if (values.some(value => value == null)) {
        const scan = await conn.prepare(`${query} LIMIT 1 OFFSET ?`)
        for (let index = 0; ; index++) {
          const candidate = await scan.get<Record<string, unknown>>(limit, index)
          if (!candidate) break
          checkChangeBytes(rowBytes(candidate), limit, table)
        }
        break
      }
      row = await following.get<Record<string, unknown>>(limit, ...values)
    }
  }
  return Math.max(1, Math.min(pageRows, Math.floor(Math.min(limit, 1024 * 1024) / Math.max(1, upper + 8))))
}
function balancedSum(parts: readonly string[]): string {
  if (parts.length < 2) return parts[0] ?? '0'
  const half = Math.floor(parts.length / 2)
  return '(' + balancedSum(parts.slice(0, half)) + '+' + balancedSum(parts.slice(half)) + ')'
}
