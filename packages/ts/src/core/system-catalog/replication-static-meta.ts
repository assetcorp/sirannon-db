import type { SQLiteConnection } from '../driver/types.js'
import { META_TABLE } from '../internal-tables.js'
import { ensureMetaTable, selectMetaValue, upsertMetaValue } from './meta-table.js'
import { selectTableExists } from './sqlite-catalog.js'

export const STATIC_LOG_META_KEY = 'replication_static_log'

const DECIMAL_DIGITS = /^\d+$/

/**
 * Says which node of a static topology a change log belongs to, and how much of that node's history pruning has
 * deleted from the log.
 *
 * @internal
 */
export interface StaticLogRecord {
  /** Holds the node's ID, or `null` when pruning came before the first start of an engine that records it. */
  nodeId: string | null
  /**
   * Holds the highest sequence among the deleted changes that the node made, or among the deleted changes of every node
   * while the node is unknown.
   */
  deletedThrough: bigint
}

/**
 * Returns the record of a change log that a node of a static topology replicates. The function only reads, so that a
 * reader connection can call it.
 *
 * @param conn - The connection to read through.
 * @returns The record, or `null` when the database holds none or the stored value is malformed.
 * @internal
 */
export async function selectStaticLogRecord(conn: SQLiteConnection): Promise<StaticLogRecord | null> {
  if (!(await selectTableExists(conn, META_TABLE))) return null
  const raw = await selectMetaValue(conn, STATIC_LOG_META_KEY)
  if (raw === null) return null
  try {
    const parsed: unknown = JSON.parse(raw)
    if (typeof parsed !== 'object' || parsed === null) return null
    const nodeId: unknown = Reflect.get(parsed, 'nodeId')
    const deletedThrough: unknown = Reflect.get(parsed, 'deletedThrough')
    if (nodeId !== null && typeof nodeId !== 'string') return null
    if (typeof deletedThrough !== 'string' || !DECIMAL_DIGITS.test(deletedThrough)) return null
    return { nodeId, deletedThrough: BigInt(deletedThrough) }
  } catch {
    return null
  }
}

/**
 * Stores the record of a change log that a node of a static topology replicates.
 *
 * @param conn - The connection to write through.
 * @param record - The record, which replaces any stored one.
 * @returns A promise that settles once SQLite has written the record.
 * @internal
 */
export async function upsertStaticLogRecord(conn: SQLiteConnection, record: StaticLogRecord): Promise<void> {
  await ensureMetaTable(conn)
  await upsertMetaValue(
    conn,
    STATIC_LOG_META_KEY,
    JSON.stringify({ nodeId: record.nodeId, deletedThrough: record.deletedThrough.toString() }),
  )
}
