import { CompactionError } from './compaction/errors.js'
import type { SQLiteConnection } from './driver/types.js'
import { EncryptionError } from './encryption/errors.js'
import { ConnectionPoolError, SirannonError } from './errors.js'
import type { FileReplacement } from './file-replacement.js'
import { StorageError, StorageMoveUnderway } from './storage/errors.js'

function replacementInProgress(replacement: FileReplacement): SirannonError {
  if (replacement === 'storage move') return new StorageMoveUnderway()
  const message = `The database is replacing its file to finish a ${replacement}, so its connections reopen once the replacement ends; retry the call`
  if (replacement === 'snapshot installation')
    return new SirannonError('The replica is installing a snapshot', 'REPLICATION_ERROR')
  return replacement === 'compaction'
    ? new CompactionError(message, 'COMPACTION_IN_PROGRESS')
    : new EncryptionError(message, 'ENCRYPTION_CHANGE_IN_PROGRESS')
}

/**
 * Returns the error that a call on a pool fails with: closed, waiting for a key change or a compaction to replace the
 * file, or left without connections when the reopen after that replacement failed, and `null` when the pool can serve
 * the call.
 *
 * @param closed - Whether the pool is closed.
 * @param suspendedFor - The replacement that has closed the readers and not reopened the pool yet, or `null`.
 * @param reopenFailure - The error of the last failed reopen, or `null`.
 * @returns The error, or `null`.
 * @internal
 */
export function poolUnavailableError(
  closed: boolean,
  suspendedFor: FileReplacement | null,
  reopenFailure: unknown,
): Error | null {
  if (closed) return new ConnectionPoolError('Connection pool is closed')
  if (suspendedFor !== null && reopenFailure !== null) {
    if (reopenFailure instanceof SirannonError) return reopenFailure
    if (suspendedFor === 'snapshot installation')
      return new ConnectionPoolError('The replica could not reopen the database after installing a snapshot')
    if (suspendedFor === 'storage move')
      return new ConnectionPoolError('The database cannot open its connections after a storage move, so open it again')
    return new ConnectionPoolError(
      suspendedFor === 'compaction'
        ? 'The database could not open its connections again after a compaction replaced its file; close it and open it again'
        : 'The database could not open its connections again after a key change replaced its file; close it and open it again under the new key',
    )
  }
  if (suspendedFor !== null) return replacementInProgress(suspendedFor)
  return null
}

/**
 * Returns a promise that rejects with the error that {@link poolUnavailableError} returns, for a caller that has to
 * wait on the pool, or `null` while the pool is available.
 *
 * @param closed - Whether the pool is closed.
 * @param suspendedFor - The replacement that has closed the readers and not reopened the pool yet, or `null`.
 * @param reopenFailure - The error of the last failed reopen, or `null`.
 * @returns The rejected promise, or `null`.
 * @internal
 */
export function poolUnavailableRejection(
  closed: boolean,
  suspendedFor: FileReplacement | null,
  reopenFailure: unknown,
): Promise<never> | null {
  const unavailable = poolUnavailableError(closed, suspendedFor, reopenFailure)
  return unavailable === null ? null : Promise.reject(unavailable)
}

/**
 * Returns the error that stops a key change or a compaction when a read holds a reader past the drain timeout.
 *
 * @param drainTimeoutMs - The timeout that the read ran past.
 * @param replacement - The replacement that waited for the read.
 * @returns The error for the operation that could not replace the file.
 * @internal
 */
export function readHeldPastDrainTimeout(drainTimeoutMs: number, replacement: FileReplacement): SirannonError {
  if (replacement === 'snapshot installation')
    return new SirannonError('A read held the replica open during snapshot installation', 'REPLICATION_ERROR')
  if (replacement === 'storage move')
    return new StorageError(
      `A read holds a connection for more than ${drainTimeoutMs} ms, so the storage move stops and the database keeps its place`,
      'STORAGE_CONFLICT',
    )
  return new EncryptionError(
    `A read held a reader connection for longer than ${drainTimeoutMs} ms, so the ${replacement} stopped before it replaced the file`,
    'ENCRYPTION_CHANGE_ABORTED',
  )
}

/**
 * Returns `true` once `register` reports that every read has settled, or `false` when the timeout passes first.
 *
 * @param register - Receives the function to call once every read has settled, or `null` to remove it.
 * @param timeoutMs - How long to wait.
 * @returns Whether the reads settled in time.
 * @internal
 */
export async function readsSettleWithin(
  register: (settled: (() => void) | null) => void,
  timeoutMs: number,
): Promise<boolean> {
  let timer: ReturnType<typeof setTimeout> | undefined
  const drained = await Promise.race([
    new Promise<boolean>(resolve => {
      register(() => resolve(true))
    }),
    new Promise<boolean>(resolve => {
      timer = setTimeout(() => resolve(false), timeoutMs)
    }),
  ])
  clearTimeout(timer)
  register(null)
  return drained
}

/**
 * Closes each connection in order and reports any failure after every close has settled.
 *
 * @param connections - The connections to close.
 * @throws The first Sirannon error from a close, or a connection pool error for other failures.
 * @internal
 */
export async function closeConnections(connections: readonly (SQLiteConnection | null)[]): Promise<void> {
  let failures = 0
  let failure: SirannonError | undefined
  for (const conn of connections) {
    if (!conn) continue
    try {
      await conn.close()
    } catch (error) {
      failures++
      if (error instanceof SirannonError) failure ??= error
    }
  }
  if (failure) throw failure
  if (failures > 0) throw new ConnectionPoolError(`Failed to close ${failures} connection(s)`)
}

/**
 * Waits for an idle writer to close before its pool replaces it. A worker that exited has released its connection.
 *
 * @param writer - The connection that the pool is retiring.
 * @returns A promise that resolves when the connection has closed or its worker has exited.
 * @internal
 */
export async function finishIdleWriterClose(writer: SQLiteConnection): Promise<void> {
  try {
    await writer.close()
  } catch (error) {
    if (!(error instanceof SirannonError && error.code === 'WRITER_WORKER_EXIT')) throw error
  }
}

/**
 * Tracks the idle connections that a pool is closing.
 * @internal
 */
export class IdleConnectionCloses {
  pending: Promise<void> | null = null

  track(closing: Promise<void>): void {
    const tracked = Promise.all([this.pending, closing]).then(() => undefined)
    this.pending = tracked
    void tracked.finally(() => {
      if (this.pending === tracked) this.pending = null
    })
  }
}
