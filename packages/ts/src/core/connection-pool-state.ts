import type { SQLiteConnection } from './driver/types.js'
import { EncryptionError } from './encryption/errors.js'
import { ConnectionPoolError, SirannonError } from './errors.js'

/**
 * Returns the error that a call on a pool fails with: closed, waiting for a key change to replace the file, or left
 * without connections when the reopen after a key change failed, and `null` when the pool can serve the call.
 *
 * @param closed - Whether the pool is closed.
 * @param suspended - Whether a key change has closed the readers and not reopened the pool yet.
 * @param reopenFailure - The error of the last failed reopen, or `null`.
 * @returns The error, or `null`.
 * @internal
 */
export function poolUnavailableError(closed: boolean, suspended: boolean, reopenFailure: unknown): Error | null {
  if (closed) return new ConnectionPoolError('Connection pool is closed')
  if (suspended && reopenFailure !== null) {
    if (reopenFailure instanceof SirannonError) return reopenFailure
    return new ConnectionPoolError(
      'The database could not open its connections again after a key change replaced its file; close it and open it again under the new key',
    )
  }
  if (suspended) {
    return new EncryptionError(
      'The database is replacing its file to finish a key change, so its connections reopen once the replacement ends; retry the call',
      'ENCRYPTION_CHANGE_IN_PROGRESS',
    )
  }
  return null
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
