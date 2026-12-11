import type { SQLiteConnection } from '../../core/driver/types.js'
import { availableRowidAliases } from '../../core/sql-identifiers.js'
import { checkChangeBytes, rowBytes } from '../../core/sync/change-bytes.js'
import { primaryKeyColumns, tableColumnsWithGenerated } from '../../core/system-catalog/sqlite-catalog.js'

interface StorageBounds {
  bytes: number
  ordinary: Set<string>
}

export async function startupStorageBounds(conn: SQLiteConnection, limit: number): Promise<StorageBounds> {
  const size = await conn.prepare('SELECT page_size * page_count AS bytes FROM pragma_page_size, pragma_page_count')
  const bytes = Number((await size.get<{ bytes: number }>())?.bytes ?? Infinity)
  const ordinary = new Set<string>()
  if (bytes > 0 && 3 * bytes < limit) {
    const tables = await conn.prepare("SELECT name FROM pragma_table_list WHERE schema = 'main' AND type = 'table'")
    for (const table of await tables.all<{ name: string }>()) ordinary.add(table.name)
  }
  return { bytes, ordinary }
}

const byteLengthFunctions = new WeakMap<SQLiteConnection, Promise<boolean>>()

function supportsOctetLength(conn: SQLiteConnection): Promise<boolean> {
  let supported = byteLengthFunctions.get(conn)
  if (!supported) {
    supported = conn
      .prepare("SELECT 1 FROM pragma_function_list WHERE name = 'octet_length' AND narg = 1")
      .then(statement => statement.get())
      .then(Boolean)
    byteLengthFunctions.set(conn, supported)
  }
  return supported
}

function quote(name: string) {
  return '"' + name.replaceAll('"', '""') + '"'
}

export async function snapshotPageRows(
  conn: SQLiteConnection,
  table: string,
  limit: number,
  pageRows: number,
  storage?: StorageBounds,
): Promise<number> {
  const metadata = await tableColumnsWithGenerated(conn, table)
  const columns = metadata.filter(col => col.hidden !== 1).map(col => col.name)
  const keys = primaryKeyColumns(metadata)
  const alias = keys.length ? undefined : availableRowidAliases(metadata.map(col => col.name))[0]
  if (alias) columns.push(alias)
  const keyBytes = columns.reduce((total, col) => total + Buffer.byteLength(col) + 26, 32)
  if (
    storage?.ordinary.has(table) &&
    3 * storage.bytes + keyBytes <= limit &&
    metadata.every(column => column.hidden === 0 && column.dflt_value === null)
  )
    return pageRows
  const octets = await supportsOctetLength(conn)
  const lengths = columns.map(name => {
    const col = quote(name)
    const length = octets ? `octet_length(${col})` : `length(CAST(${col} AS BLOB))`
    return `coalesce(${length},0) * CASE typeof(${col}) WHEN 'text' THEN 3 ELSE 1 END`
  })
  const size = balancedSum(lengths) + ' + ' + keyBytes
  const maximum = await (await conn.prepare(`SELECT max(${size}) AS bytes FROM ${quote(table)}`)).get<{
    bytes: number | null
  }>()
  const upper = Number(maximum?.bytes ?? 0)
  if (upper > limit) {
    const primaryKey = keys.length ? keys : [alias ?? 'rowid']
    const order = primaryKey.map(quote).join(', ')
    const projection = alias ? `${alias} AS ${alias}, *` : '*'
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
