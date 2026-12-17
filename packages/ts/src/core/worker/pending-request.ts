import type { DatabaseCopyStep } from '../driver/types.js'
import { SirannonError } from '../errors.js'
import {
  deserializeError,
  type SerializedError,
  WORKER_CANCELLED_CODE,
  WORKER_COPY_STOPPED_CODE,
  type WorkerRequestBody,
} from './protocol.js'

/**
 * Holds what the host keeps for one request that it has sent to the writer worker and that has no reply yet: the
 * callbacks that settle the caller's promise, the timers that bound the wait, and the request's kind.
 *
 * @internal
 */
export interface PendingRequest {
  resolve: (value: unknown) => void
  reject: (reason: Error) => void
  timer: NodeJS.Timeout | null
  graceTimer: NodeJS.Timeout | null
  deadlineMs: number
  cancellable: boolean
  kind: WorkerRequestBody['kind']
  onStep?: (step: DatabaseCopyStep) => void
}

const MAX_TIMER_DELAY_MS = 2_147_483_647

/**
 * Schedules a worker deadline, including delays longer than a single Node timer can hold.
 *
 * @param entry - The request that holds the active timer so that a reply can cancel it.
 * @param field - Which deadline to schedule for the request.
 * @param delayMs - How long to wait, in milliseconds.
 * @param expire - The callback to invoke when the deadline passes.
 * @internal
 */
export function armPendingTimer<K extends 'timer' | 'graceTimer'>(
  entry: Record<K, NodeJS.Timeout | null>,
  field: K,
  delayMs: number,
  expire: () => void,
): void {
  if (delayMs > MAX_TIMER_DELAY_MS) {
    const start = performance.now()
    entry[field] = setTimeout(() => {
      armPendingTimer(entry, field, Math.max(0, delayMs - (performance.now() - start)), expire)
    }, MAX_TIMER_DELAY_MS)
  } else {
    entry[field] = setTimeout(expire, delayMs)
  }
  entry[field].unref?.()
}

/**
 * Limits how long the caller waits for a writer connection to open or close.
 *
 * @param operation - The work that can finish after the caller's deadline.
 * @param timeoutMs - The deadline in milliseconds, or zero to wait until the work finishes.
 * @param kind - The operation whose timeout the caller receives.
 * @param expired - Releases resources that only the waiting caller needs.
 * @returns The result of the operation if it finishes within the deadline.
 * @internal
 */
export function withinWorkerDeadline<T>(
  operation: Promise<T>,
  timeoutMs: number,
  kind: 'open' | 'close',
  expired: () => void,
): Promise<T> {
  if (timeoutMs === 0) return operation
  const clock: { timer: NodeJS.Timeout | null } = { timer: null }
  const deadline = new Promise<never>((_, reject) => {
    armPendingTimer(clock, 'timer', timeoutMs, () => {
      reject(unresponsiveError(timeoutMs, kind))
      expired()
    })
  })
  return Promise.race([operation, deadline]).finally(() => {
    if (clock.timer) clearTimeout(clock.timer)
  })
}

/**
 * Shares one worker close across callers. After a deadline, the next caller can wait again for the same close.
 *
 * @param drained - Settles once the worker releases its channel.
 * @param timeoutMs - How long to wait, in milliseconds, or zero to wait until the worker finishes.
 * @param expired - Settles outstanding write reports when a wait expires.
 * @returns A function that waits for the close.
 * @internal
 */
export function waitForWorkerClose(
  drained: Promise<void>,
  timeoutMs: number,
  expired: () => void,
): () => Promise<void> {
  if (timeoutMs === 0) return () => drained
  let result: Promise<void> | undefined
  let notify: ((outcome: Promise<void>) => void) | undefined
  const finish = () => {
    result = drained
    notify?.(drained)
    notify = undefined
  }
  void drained.then(finish, finish)
  return () => {
    if (result) return result
    const waiting = new Promise<void>(resolve => {
      notify = resolve
    })
    result = withinWorkerDeadline(waiting, timeoutMs, 'close', () => {
      result = undefined
      notify = undefined
      expired()
    })
    return result
  }
}

/**
 * Returns the error that the host gives a caller when the writer worker sends no reply within the deadline.
 *
 * @param waitedMs - How long the host waited, in milliseconds.
 * @param kind - The request's kind, which selects the error.
 * @returns An error with code `BACKUP_STALLED` for a database copy, and with code `WRITER_WORKER_TIMEOUT` for every
 * other request.
 * @internal
 */
export function unresponsiveError(waitedMs: number, kind?: WorkerRequestBody['kind']): SirannonError {
  if (kind === 'copyDatabase') {
    return new SirannonError(
      `The writer worker moved no page of the copy for ${waitedMs}ms, so the copy was stopped and nothing it wrote is usable`,
      'BACKUP_STALLED',
    )
  }
  return new SirannonError(
    `Writer worker did not respond within ${waitedMs}ms; the operation's outcome is unknown`,
    'WRITER_WORKER_TIMEOUT',
  )
}

/**
 * Returns the error that the host gives a caller whose request the writer worker answered with an error.
 *
 * @param entry - The request.
 * @param error - The error that the worker sent.
 * @returns `WRITE_OVERLOADED` for a request that the worker dropped before it began, the unresponsive error for a
 * stopped copy, and the error that the worker sent otherwise.
 * @internal
 */
export function failedReplyError(entry: PendingRequest, error: SerializedError): Error {
  if (error.code === WORKER_CANCELLED_CODE) {
    return new SirannonError(
      `The writer worker could not take this operation within ${entry.deadlineMs}ms; it was not applied and is safe to retry`,
      'WRITE_OVERLOADED',
    )
  }
  if (error.code === WORKER_COPY_STOPPED_CODE) return unresponsiveError(entry.deadlineMs, entry.kind)
  return deserializeError(error)
}

/**
 * Returns how long the host waits for the next page of a database copy before it gives the copy up.
 *
 * @param request - The request.
 * @returns The wait in milliseconds for a database copy, or `undefined` for every other request.
 * @internal
 */
export function copyStallDeadline(request: WorkerRequestBody): number | undefined {
  if (request.kind === 'pages' && (request.request.kind === 'install' || request.request.kind === 'verify'))
    return request.request.stallTimeoutMs
  return request.kind === 'copyDatabase' ? request.stallTimeoutMs : undefined
}

/**
 * Cancels both timers of a request that has no reply yet.
 *
 * @param entry - The request.
 * @internal
 */
export function clearPendingTimers(entry: PendingRequest): void {
  if (entry.timer) clearTimeout(entry.timer)
  if (entry.graceTimer) clearTimeout(entry.graceTimer)
}
