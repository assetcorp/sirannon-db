import { ReplicationError } from './errors.js'
import type { ChangeRow } from './internal-types.js'
import type { ReplicationChange } from './types.js'

export const DEFAULT_MAX_CHANGE_BYTES = 64 * 1024 * 1024
export const BATCH_ENVELOPE_BYTES = 64 * 1024
export const BATCH_TARGET_BYTES = 1024 * 1024
const encoder = new TextEncoder()

function varint(bytes: number): number {
  let count = 1
  while (bytes >= 128) {
    bytes = Math.floor(bytes / 128)
    count++
  }
  return count
}

function field(bytes: number): number {
  return 1 + varint(bytes) + bytes
}

function stringBytes(value: string): number {
  return encoder.encode(value).byteLength
}

function columnBytes(value: unknown): number {
  if (typeof value === 'string') return field(stringBytes(value))
  if (value instanceof Uint8Array) return field(value.byteLength)
  if (typeof value === 'bigint' || (typeof value === 'number' && Number.isSafeInteger(value))) {
    const integer = BigInt(value)
    if (integer < 0n) return 11
    let size = 2
    for (let remaining = integer; remaining >= 128n; remaining >>= 7n) size++
    return size
  }
  if (typeof value === 'number') return 9
  if (value == null || typeof value === 'boolean') return 2
  throw new ReplicationError('The change contains a value that the replication protocol cannot encode')
}

/** Returns the protobuf size of the row in a sync page.
 * @param row - The SQLite row.
 * @returns The number of bytes in RowData.
 * @internal
 */
export function rowBytes(row: Record<string, unknown>): number {
  let size = 0
  for (const [key, value] of Object.entries(row)) {
    size += field((key ? field(stringBytes(key)) : 0) + field(columnBytes(value)))
  }
  return size
}

/** Measures the encoded change before the primary commits it.
 * @param change - The change that the sender will encode.
 * @returns The number of bytes in ReplicationChange.
 * @internal
 */
export function changeBytes(change: ReplicationChange): number {
  let size = 0
  for (const value of [
    change.table,
    change.operation,
    change.rowId,
    change.hlc,
    change.txId,
    change.nodeId,
    change.ddlStatement,
  ]) {
    if (value) size += field(stringBytes(value))
  }
  for (const row of [change.primaryKey, change.newData, change.oldData]) {
    if (row != null) size += field(rowBytes(row))
  }
  return size
}

/** Bounds the encoded size from the text in the log so that small writes can skip a second decode.
 * @param row - The stamped change.
 * @returns An upper bound including the repeated primary-key values and all field headers.
 * @internal
 */
export function changeSizeBound(row: ChangeRow): number {
  return (
    128 +
    16 *
      ((row.new_data?.length ?? 0) +
        (row.old_data?.length ?? 0) +
        row.table_name.length +
        String(row.row_id).length +
        row.hlc.length +
        row.tx_id.length +
        row.node_id.length)
  )
}

/** Checks the configured limit against gRPC's signed message length.
 * @param configured - The largest change in bytes, or undefined for 64 MiB.
 * @returns The configured limit.
 * @internal
 */
export function maxChangeBytes(configured: number | undefined): number {
  const size = configured === undefined ? DEFAULT_MAX_CHANGE_BYTES : configured
  if (!Number.isSafeInteger(size) || size < 1 || size > 2_147_483_647 - BATCH_ENVELOPE_BYTES)
    throw new ReplicationError('maxChangeBytes must fit a positive gRPC message length including its 64 KiB envelope')
  return size
}

/** Refuses a change or snapshot row that a replica could not receive.
 * @param size - Its encoded size in bytes.
 * @param limit - The configured maximum.
 * @param table - The affected table.
 * @internal
 */
export function checkChangeBytes(size: number, limit: number, table: string): void {
  if (size > limit)
    throw new ReplicationError(
      `The encoded change in table '${table}' is ${size} bytes and exceeds maxChangeBytes (${limit})`,
    )
}
