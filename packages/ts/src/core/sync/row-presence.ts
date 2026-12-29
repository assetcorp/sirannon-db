import { pkRef } from '../cdc/conflict-sql.js'
import type { SQLiteConnection } from '../driver/types.js'
import { escId } from '../sql-identifiers.js'
import { selectTableExists, tableColumnsWithGenerated } from '../system-catalog/index.js'
import { declaredKey, rowKeyMatch } from './row-identity.js'

const KEY_SEPARATOR = '-'
const MAX_KEY_SPLITS = 64
const TEXT_COMPARABLE_TYPE_RE = /INT|CHAR|CLOB|TEXT/i

interface KeySplit {
  rowId: string
  known: string[]
  rest: string
}

/**
 * Returns the rows that a table does not hold, out of the rows that the change log records under some IDs.
 *
 * The log joins the columns of a composite key with `-`, which the values can contain too, so the function looks up
 * every way to split an ID. It leaves out an ID with more ways to split it than it looks up.
 *
 * @param conn - The connection to read the table through.
 * @param table - The stored name of the table.
 * @param rowIds - The IDs, as the change log records them.
 * @returns The IDs of the absent rows, or no IDs when the database holds no such table.
 * @internal
 */
export async function selectAbsentRows(
  conn: SQLiteConnection,
  table: string,
  rowIds: readonly string[],
): Promise<string[]> {
  if (!(await selectTableExists(conn, table))) return []
  const lookups = await keyLookupSql(conn, table)
  const absent = new Set(rowIds)
  const splitCounts = new Map<string, number>()
  let splits: KeySplit[] = [...absent].map(rowId => ({ rowId, known: [], rest: rowId }))

  for (let column = 0; column < lookups.length - 1; column++) {
    splits = splits.flatMap(split => splitOnce(split, splitCounts))
    for (const [rowId, count] of splitCounts) if (count > MAX_KEY_SPLITS) absent.delete(rowId)
    splits = splits.filter(split => absent.has(split.rowId))
    if (column < lookups.length - 2) {
      const held = await selectHeldKeys(conn, lookups[column], splits, split => split.known)
      splits = splits.filter((_, at) => held.has(at))
    }
  }

  const held = await selectHeldKeys(conn, lookups[lookups.length - 1], splits, split => [
    ...split.known,
    split.rest,
    split.rowId,
  ])
  for (const at of held) absent.delete(splits[at].rowId)
  return [...absent]
}

function splitOnce({ rowId, known, rest }: KeySplit, counts: Map<string, number>): KeySplit[] {
  const splits: KeySplit[] = []
  let count = counts.get(rowId) ?? 0
  for (let at = rest.indexOf(KEY_SEPARATOR); at !== -1; at = rest.indexOf(KEY_SEPARATOR, at + 1)) {
    if (++count > MAX_KEY_SPLITS) break
    splits.push({ rowId, known: [...known, rest.slice(0, at)], rest: rest.slice(at + KEY_SEPARATOR.length) })
  }
  counts.set(rowId, count)
  return splits
}

async function selectHeldKeys(
  conn: SQLiteConnection,
  sql: string,
  splits: readonly KeySplit[],
  valuesOf: (split: KeySplit) => string[],
): Promise<Set<number>> {
  if (splits.length === 0) return new Set()
  const stmt = await conn.prepare(sql)
  const rows = await stmt.all<{ at: number | bigint }>(JSON.stringify(splits.map(valuesOf)))
  return new Set(rows.map(row => Number(row.at)))
}

async function keyLookupSql(conn: SQLiteConnection, table: string): Promise<string[]> {
  const key = await declaredKey(conn, table)
  const match = await rowKeyMatch(conn, key, table)
  const columns = key.columns.length ? key.columns : match.columns
  const source = `"${escId(table)}"`
  const textComparable = new Set(key.aliases)
  for (const { name, type } of await tableColumnsWithGenerated(conn, table)) {
    if (TEXT_COMPARABLE_TYPE_RE.test(type)) textComparable.add(name)
  }

  return columns.map((_, last) => {
    const conditions: string[] = []
    for (const [at, column] of match.columns.entries()) {
      const part = columns.indexOf(column)
      if (part > last) continue
      const value = `json_extract(wanted.value, '$[${part}]')`
      conditions.push(
        textComparable.has(column)
          ? `${match.terms[at]} = ${value}`
          : `${match.terms[at]} IN (${value}, CAST(${value} AS BLOB), CAST(${value} AS NUMERIC))`,
      )
    }
    if (last === columns.length - 1) {
      const rowId = `json_extract(wanted.value, '$[${columns.length}]')`
      conditions.push(`CAST(${pkRef(columns, source)} AS TEXT) = ${rowId} COLLATE BINARY`)
    }
    return `SELECT wanted.key AS at FROM json_each(?) AS wanted
            WHERE EXISTS (SELECT 1 FROM ${source} WHERE ${conditions.join(' AND ')})`
  })
}
