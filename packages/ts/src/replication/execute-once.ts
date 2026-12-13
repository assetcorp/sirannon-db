import { createHash } from 'node:crypto'
import { splitMigrationScript } from '../core/cdc/migration-statements.js'
import { SirannonError } from '../core/errors.js'
import type { ExecuteResult, Params, QueryOptions } from '../core/types.js'
import type { ReplicationEngine } from './engine/engine.js'
import { writeTarget } from './engine/statement-operation.js'
import { activeTransaction } from './engine/transaction-context.js'
import { WriteConcernError } from './errors.js'

/**
 * Creates the application table that records the result of each {@link executeOnce} call.
 * Apply this migration once on the primary. Keep the table under change capture and restrict
 * writes to trusted code. Keep each receipt for as long as a caller can retry the request.
 * @public
 */
export const WRITE_RECEIPTS_SCHEMA = `CREATE TABLE write_receipts (
  request_key TEXT PRIMARY KEY NOT NULL,
  fingerprint TEXT NOT NULL,
  affected INTEGER NOT NULL,
  row_id TEXT NOT NULL,
  confirmation INTEGER NOT NULL,
  created_ms INTEGER NOT NULL
)`

/** A write that a caller can repeat after losing the primary's reply.
 * @public
 */
export interface RetryableWrite {
  /** A stable identifier that the application derives from the authenticated caller. */
  scope: string
  /** A unique identifier that the caller reuses only for this write. */
  requestId: string
  /** One trusted INSERT, UPDATE, DELETE, or REPLACE statement. */
  sql: string
  /** The values to bind to the statement. */
  params?: Params
}

function invalid(message: string): never {
  throw new SirannonError(message, 'INVALID_REQUEST')
}

function bounded(value: string): string {
  if (typeof value !== 'string' || !value.trim() || Buffer.byteLength(value) > 1024)
    invalid('The caller scope and request ID must each contain 1 to 1024 bytes')
  return value
}

function snapshot(value: unknown) {
  if (value === null || typeof value === 'string' || typeof value === 'bigint' || typeof value === 'boolean')
    return value
  if (typeof value === 'number' && Number.isFinite(value)) return value
  if (value instanceof Uint8Array) return new Uint8Array(value)
  invalid('A retryable write needs scalar parameters or byte arrays')
}

function bindings(params?: Params): Params {
  if (params === undefined) return []
  if (Array.isArray(params)) return Array.from(params, snapshot)
  if (
    !params ||
    typeof params !== 'object' ||
    (Object.getPrototypeOf(params) !== Object.prototype && Object.getPrototypeOf(params) !== null)
  )
    invalid('Expected positional or named parameters')
  return Object.fromEntries(
    Object.keys(params)
      .sort()
      .map(key => [key, snapshot(params[key])]),
  )
}

function digest(values: unknown[]): string {
  const text = JSON.stringify(values, (_, value) => {
    if (typeof value === 'bigint') return ['integer', String(value)]
    if (Object.is(value, -0)) return ['number', '-0']
    if (value instanceof Uint8Array) return ['bytes', Buffer.from(value).toString('base64')]
    return value
  })
  return createHash('sha256').update(text).digest('hex')
}

/**
 * Executes a write once on the current primary and waits for confirmation on every call.
 * Install {@link WRITE_RECEIPTS_SCHEMA} before the first call. After a timeout, retry with the
 * same scope, request ID, statement, and parameters. A different write under the same key fails
 * with `INVALID_REQUEST`. Deleting a receipt allows the write to execute again.
 *
 * @param engine - The primary of a group that uses a coordinator.
 * @param request - The caller, request ID, and statement to execute.
 * @param options - The execution deadline and the write concern, either majority or all.
 * @returns The change count and last inserted row ID of the first committed execution.
 * @public
 */
export async function executeOnce(
  engine: ReplicationEngine,
  request: RetryableWrite,
  options?: QueryOptions,
): Promise<ExecuteResult> {
  if (!engine.isCoordinatorMode() || activeTransaction(engine))
    invalid('A retryable write needs a separate transaction on a coordinated primary')
  if (!request || typeof request !== 'object') invalid('Expected a retryable write')
  const { scope, requestId, sql } = request
  const key = digest([bounded(scope), bounded(requestId)])
  const target = typeof sql === 'string' && writeTarget(sql)
  if (!target || target === 'write_receipts' || sql.includes('\0') || splitMigrationScript(sql).length !== 1)
    invalid('Expected one data change outside the receipt table')
  const params = bindings(request.params)
  const fingerprint = digest([sql, params])
  const writeConcern =
    options?.writeConcern === undefined ? { level: 'majority' as const } : { ...options.writeConcern }
  if (writeConcern.level !== 'majority' && writeConcern.level !== 'all')
    invalid('A retryable write requires majority or all')
  const timeout = writeConcern.timeoutMs
  if (timeout !== undefined && (!Number.isSafeInteger(timeout) || timeout < 1 || timeout > 2147483647))
    invalid('The confirmation timeout must be a whole number between 1 and 2147483647 milliseconds')
  return engine.transaction(
    async tx => {
      const [receipt] = await tx.query<{ fingerprint: string; affected: number; row_id: string }>(
        'SELECT fingerprint, affected, row_id FROM main.write_receipts WHERE request_key = ?',
        [key],
      )
      let result: ExecuteResult
      let recorded: ExecuteResult
      if (receipt) {
        if (receipt.fingerprint !== fingerprint) invalid('This request ID belongs to a different write')
        result = {
          changes: receipt.affected,
          lastInsertRowId: receipt.row_id.startsWith('b')
            ? BigInt(receipt.row_id.slice(1))
            : Number(receipt.row_id.slice(1)),
        }
        if (activeTransaction(engine)?.schema.canConfirmThroughLog('write_receipts')) return result
        recorded = await tx.execute(
          'UPDATE main.write_receipts SET confirmation = 1 - confirmation WHERE request_key = ?',
          [key],
        )
      } else {
        result = await tx.execute(sql, params)
        const id = result.lastInsertRowId
        recorded = await tx.execute(
          'INSERT INTO main.write_receipts (request_key, fingerprint, affected, row_id, confirmation, created_ms) VALUES (?, ?, ?, ?, 0, ?)',
          [key, fingerprint, result.changes, (typeof id === 'bigint' ? 'b' : 'n') + String(id), Date.now()],
        )
      }
      if (recorded.changes !== 1 || activeTransaction(engine)?.schema.missedCapture !== false)
        throw new WriteConcernError('Change capture must record the write and its receipt together')
      return result
    },
    { executionTimeoutMs: options?.executionTimeoutMs, writeConcern },
  )
}
