import type { SQLiteConnection } from '../driver/types.js'
import { META_TABLE } from '../internal-tables.js'
import { deleteMetaValue, ensureMetaTable, selectMetaValue, upsertMetaValue } from './meta-table.js'
import { STATIC_LOG_META_KEY } from './replication-static-meta.js'
import { selectTableExists } from './sqlite-catalog.js'

const PRIMARY_TERM_START_META_KEY = 'replication_primary_term_start'
const ANCHORED_TERM_META_KEY = 'replication_anchored_term'
const HISTORY_BASE_META_KEY = 'replication_history_base'
const QUARANTINED_META_KEY = 'replication_quarantined'
const COPY_REQUEST_META_KEY = 'replication_copy_request_id'
const FORMER_SOURCE_REPLICAS_META_KEY = 'replication_former_source_replicas'
const DECIMAL_DIGITS = /^\d+$/

/**
 * Removes the source node's replication state from a shared snapshot.
 * @param conn - The writer for the private copy.
 * @internal
 */
export async function deleteLocalHistory(conn: SQLiteConnection): Promise<void> {
  for (const key of [
    PRIMARY_TERM_START_META_KEY,
    ANCHORED_TERM_META_KEY,
    HISTORY_BASE_META_KEY,
    QUARANTINED_META_KEY,
    COPY_REQUEST_META_KEY,
    FORMER_SOURCE_REPLICAS_META_KEY,
    STATIC_LOG_META_KEY,
  ]) {
    await deleteMetaValue(conn, key)
  }
}

/**
 * Identifies one transaction of a replication group's history by its `txId` and its highest HLC.
 *
 * @internal
 */
export interface StoredHistoryPoint {
  /** Holds the highest HLC among the transaction's changes. */
  hlc: string
  /** Identifies the transaction. */
  txId: string
}

/**
 * Locates the start of a node's term as primary in that node's change log.
 *
 * @internal
 */
export interface StoredTermStart {
  /** Holds the primary term. */
  term: bigint
  /** Holds the newest history position in the change log when the term began. */
  seq: bigint
}

function parseTermStart(raw: string | null): StoredTermStart | null {
  if (raw === null) return null
  try {
    const parsed: unknown = JSON.parse(raw)
    if (typeof parsed !== 'object' || parsed === null) return null
    const term: unknown = Reflect.get(parsed, 'term')
    const seq: unknown = Reflect.get(parsed, 'seq')
    if (typeof term !== 'string' || typeof seq !== 'string') return null
    if (!DECIMAL_DIGITS.test(term) || !DECIMAL_DIGITS.test(seq)) return null
    return { term: BigInt(term), seq: BigInt(seq) }
  } catch {
    return null
  }
}

function parseHistoryPoint(raw: string | null): StoredHistoryPoint | null {
  if (raw === null) return null
  try {
    const parsed: unknown = JSON.parse(raw)
    if (typeof parsed !== 'object' || parsed === null) return null
    const hlc: unknown = Reflect.get(parsed, 'hlc')
    const txId: unknown = Reflect.get(parsed, 'txId')
    if (typeof hlc !== 'string' || typeof txId !== 'string' || hlc === '') return null
    return { hlc, txId }
  } catch {
    return null
  }
}

/**
 * Returns where this node's term as primary began in its change log, or null before the node records a term start.
 *
 * @param conn - The connection to read through.
 * @returns The recorded term and position, or null when none is recorded or the stored value is malformed.
 *
 * @internal
 */
export async function selectPrimaryTermStart(conn: SQLiteConnection): Promise<StoredTermStart | null> {
  await ensureMetaTable(conn)
  return parseTermStart(await selectMetaValue(conn, PRIMARY_TERM_START_META_KEY))
}

/**
 * Records where this node's term as primary begins in its change log.
 *
 * @param conn - The connection to write through.
 * @param termStart - The term and the newest history position in the change log when the term began.
 *
 * @internal
 */
export async function upsertPrimaryTermStart(conn: SQLiteConnection, termStart: StoredTermStart): Promise<void> {
  await ensureMetaTable(conn)
  await upsertMetaValue(
    conn,
    PRIMARY_TERM_START_META_KEY,
    JSON.stringify({ term: termStart.term.toString(), seq: termStart.seq.toString() }),
  )
}

/**
 * Forgets where this node's term as primary began, so that the node reads no term start until it records another.
 *
 * @param conn - The connection to write through.
 *
 * @internal
 */
export async function deletePrimaryTermStart(conn: SQLiteConnection): Promise<void> {
  await ensureMetaTable(conn)
  await deleteMetaValue(conn, PRIMARY_TERM_START_META_KEY)
}

/**
 * Returns the primary term whose history this node last reconciled its history with, or null before the first time.
 *
 * @param conn - The connection to read through.
 * @returns The recorded term, or null when none is recorded or the stored value is malformed.
 *
 * @internal
 */
export async function selectAnchoredTerm(conn: SQLiteConnection): Promise<bigint | null> {
  await ensureMetaTable(conn)
  const raw = await selectMetaValue(conn, ANCHORED_TERM_META_KEY)
  return raw !== null && DECIMAL_DIGITS.test(raw) ? BigInt(raw) : null
}

/**
 * Records the primary term whose history this node has reconciled its history with.
 *
 * @param conn - The connection to write through.
 * @param term - The reconciled term.
 *
 * @internal
 */
export async function upsertAnchoredTerm(conn: SQLiteConnection, term: bigint): Promise<void> {
  await ensureMetaTable(conn)
  await upsertMetaValue(conn, ANCHORED_TERM_META_KEY, term.toString())
}

/**
 * Returns whether this node's database records a primary term, which it does once the node has held a replication
 * group's history. The function only reads, so that a reader connection can call it.
 *
 * @param conn - The connection to read through.
 * @returns `true` when the database records the term that the node reconciled with or the start of its term as primary.
 *
 * @internal
 */
export async function selectHoldsGroupHistory(conn: SQLiteConnection): Promise<boolean> {
  if (!(await selectTableExists(conn, META_TABLE))) return false
  return (
    (await selectMetaValue(conn, ANCHORED_TERM_META_KEY)) !== null ||
    (await selectMetaValue(conn, PRIMARY_TERM_START_META_KEY)) !== null
  )
}

/**
 * Returns the newest history transaction that this node holds without a change-log entry, because a full copy brought
 * its rows or because pruning deleted its changes, or null when the node records none. The function only reads, so that
 * the connection of a read snapshot can call it.
 *
 * @param conn - The connection to read through.
 * @returns That transaction, or null.
 *
 * @internal
 */
export async function selectHistoryBase(conn: SQLiteConnection): Promise<StoredHistoryPoint | null> {
  if (!(await selectTableExists(conn, META_TABLE))) return null
  return parseHistoryPoint(await selectMetaValue(conn, HISTORY_BASE_META_KEY))
}

/**
 * Records the newest history transaction that this node holds without a change-log entry, or forgets the recorded one
 * when a full copy named none.
 *
 * @param conn - The connection to write through.
 * @param point - The newest history transaction in the copy or among the changes that pruning deletes, or null.
 *
 * @internal
 */
export async function upsertHistoryBase(conn: SQLiteConnection, point: StoredHistoryPoint | null): Promise<void> {
  await ensureMetaTable(conn)
  await upsertMetaValue(conn, HISTORY_BASE_META_KEY, point ? JSON.stringify({ hlc: point.hlc, txId: point.txId }) : '')
}

/**
 * Returns the request ID of the last full copy that this node completed, or null before it completes one.
 *
 * @param conn - The connection to read through.
 * @returns That request ID, or null when none is recorded.
 *
 * @internal
 */
export async function selectCopyRequestId(conn: SQLiteConnection): Promise<string | null> {
  await ensureMetaTable(conn)
  const raw = await selectMetaValue(conn, COPY_REQUEST_META_KEY)
  return raw === null || raw === '' ? null : raw
}

/**
 * Records the request ID of the full copy that this node has completed, which every later acknowledgement carries.
 *
 * @param conn - The connection to write through.
 * @param requestId - The completed copy's request ID.
 *
 * @internal
 */
export async function upsertCopyRequestId(conn: SQLiteConnection, requestId: string): Promise<void> {
  await ensureMetaTable(conn)
  await upsertMetaValue(conn, COPY_REQUEST_META_KEY, requestId)
}

/**
 * Returns the nodes that once sent this node their changes and have since connected as its replicas.
 *
 * @param conn - The connection to read through.
 * @returns The node IDs, or an empty list when none is recorded or the stored value is malformed.
 *
 * @internal
 */
export async function selectFormerSourceReplicas(conn: SQLiteConnection): Promise<string[]> {
  if (!(await selectTableExists(conn, META_TABLE))) return []
  const raw = await selectMetaValue(conn, FORMER_SOURCE_REPLICAS_META_KEY)
  if (raw === null) return []
  try {
    const parsed: unknown = JSON.parse(raw)
    return Array.isArray(parsed) ? parsed.filter(id => typeof id === 'string') : []
  } catch {
    return []
  }
}

/**
 * Records the nodes that once sent this node their changes and have since connected as its replicas.
 *
 * @param conn - The connection to write through.
 * @param nodeIds - The node IDs, which replace the recorded ones.
 *
 * @internal
 */
export async function upsertFormerSourceReplicas(conn: SQLiteConnection, nodeIds: readonly string[]): Promise<void> {
  await ensureMetaTable(conn)
  await upsertMetaValue(conn, FORMER_SOURCE_REPLICAS_META_KEY, JSON.stringify(nodeIds))
}

/**
 * Returns whether this node's database holds writes for which the group quarantined it. The record stays true from
 * the moment that the node finds itself faulted until a full copy replaces its rows.
 *
 * @param conn - The connection to read through.
 * @returns True while the quarantined writes remain.
 *
 * @internal
 */
export async function selectQuarantined(conn: SQLiteConnection): Promise<boolean> {
  await ensureMetaTable(conn)
  return (await selectMetaValue(conn, QUARANTINED_META_KEY)) === 'true'
}

/**
 * Records whether this node's database holds writes for which the group quarantined it.
 *
 * @param conn - The connection to write through.
 * @param quarantined - True once the node finds itself faulted, and false once a full copy replaces its rows.
 *
 * @internal
 */
export async function upsertQuarantined(conn: SQLiteConnection, quarantined: boolean): Promise<void> {
  await ensureMetaTable(conn)
  await upsertMetaValue(conn, QUARANTINED_META_KEY, quarantined ? 'true' : 'false')
}
