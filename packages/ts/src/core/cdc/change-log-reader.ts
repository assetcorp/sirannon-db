import type { SQLiteConnection } from '../driver/types.js'
import {
  selectChangesAfterSeqSql,
  selectTablesChangesInRangeSql,
  tableColumnsWithGenerated,
  textAffinityColumns,
} from '../system-catalog/index.js'
import type { ChangeEvent } from '../types.js'
import { changedAtToEventTimestamp } from './encoding.js'
import { decodeLoggedRow, UnreadableChangeError } from './logged-row.js'
import type { StatementCache } from './statement-cache.js'
import type { ChangeRow } from './types.js'

const MAX_TRANSACTION_CARRY_ROWS = 50_000

export interface PollResult {
  events: ChangeEvent[]
  lastSeq: bigint
  atTxBoundary: boolean
  /** The error for the change at `lastSeq`, when the subscribers miss that change because no parser can read it. */
  unreadable?: UnreadableChangeError
}

function rowToEvent(row: ChangeRow, textColumns: ReadonlySet<string> | undefined): ChangeEvent {
  return {
    type: row.operation.toLowerCase() as 'insert' | 'update' | 'delete',
    table: row.table_name,
    row: row.new_data ? decodeLoggedRow(row.new_data, row, textColumns) : {},
    oldRow: row.old_data ? decodeLoggedRow(row.old_data, row, textColumns) : undefined,
    seq: BigInt(row.seq),
    timestamp: changedAtToEventTimestamp(row.changed_at),
    rowId: String(row.row_id),
    ...(row.node_id ? { origin: row.node_id } : {}),
    ...(row.hlc ? { hlc: row.hlc } : {}),
    ...(row.tx_id ? { txId: row.tx_id } : {}),
  }
}

class RowDecoder {
  private readonly textColumns = new Map<string, ReadonlySet<string>>()

  constructor(private readonly conn: SQLiteConnection) {}

  async decode(rows: readonly ChangeRow[]): Promise<(ChangeEvent | UnreadableChangeError)[]> {
    for (const { table_name: table } of rows) {
      if (this.textColumns.has(table)) continue
      this.textColumns.set(table, textAffinityColumns(await tableColumnsWithGenerated(this.conn, table)))
    }
    return rows.map(row => {
      try {
        return rowToEvent(row, this.textColumns.get(row.table_name))
      } catch (error) {
        if (error instanceof UnreadableChangeError) return error
        throw error
      }
    })
  }
}

export async function pollChanges(
  conn: SQLiteConnection,
  cache: StatementCache,
  changesTable: string,
  afterSeq: bigint,
  batchSize: number,
): Promise<PollResult | null> {
  const stmt = await cache.get(conn, 'poll', selectChangesAfterSeqSql(changesTable))
  const decoder = new RowDecoder(conn)

  const rows = (await stmt.all(afterSeq.toString(), batchSize + 1)) as ChangeRow[]
  if (rows.length === 0) return null

  const emitted = rows.length > batchSize ? rows.slice(0, batchSize) : rows
  const peekedBeyondBatch = rows[batchSize]
  const openTxId = emitted[emitted.length - 1].tx_id

  const events: ChangeEvent[] = []
  let lastSeq = afterSeq
  for (const decoded of await decoder.decode(emitted)) {
    if (decoded instanceof UnreadableChangeError) return beforeUnreadable(events, lastSeq, decoded)
    events.push(decoded)
    lastSeq = decoded.seq
  }

  if (peekedBeyondBatch === undefined || !openTxId || (peekedBeyondBatch.tx_id ?? '') !== openTxId) {
    return { events, lastSeq, atTxBoundary: true }
  }

  let carried = 0
  while (carried < MAX_TRANSACTION_CARRY_ROWS) {
    const tail = (await stmt.all(lastSeq.toString(), batchSize)) as ChangeRow[]
    if (tail.length === 0) {
      return { events, lastSeq, atTxBoundary: true }
    }
    const decodedTail = await decoder.decode(tail)
    for (const [index, row] of tail.entries()) {
      if ((row.tx_id ?? '') !== openTxId) {
        return { events, lastSeq, atTxBoundary: true }
      }
      const decoded = decodedTail[index]
      if (decoded instanceof UnreadableChangeError) return beforeUnreadable(events, lastSeq, decoded)
      events.push(decoded)
      lastSeq = decoded.seq
      carried += 1
    }
    if (tail.length < batchSize) {
      return { events, lastSeq, atTxBoundary: true }
    }
  }

  return { events, lastSeq, atTxBoundary: false }
}

function beforeUnreadable(events: ChangeEvent[], lastSeq: bigint, unreadable: UnreadableChangeError): PollResult {
  if (events.length > 0) return { events, lastSeq, atTxBoundary: false }
  return { events, lastSeq: unreadable.seq, atTxBoundary: false, unreadable }
}

export async function readSinceTables(
  conn: SQLiteConnection,
  cache: StatementCache,
  changesTable: string,
  tables: readonly string[],
  afterSeq: bigint,
  upToSeq: bigint,
  limit: number,
): Promise<ChangeEvent[]> {
  if (tables.length === 0) return []

  const stmt = await cache.get(
    conn,
    `read_since_tables_${tables.length}`,
    selectTablesChangesInRangeSql(changesTable, tables.length),
  )
  const rows = (await stmt.all(...tables, afterSeq.toString(), upToSeq.toString(), limit)) as ChangeRow[]
  return (await new RowDecoder(conn).decode(rows)).map(decoded => {
    if (decoded instanceof UnreadableChangeError) throw decoded
    return decoded
  })
}
