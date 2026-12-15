import type { ServerCapabilityCheck } from './server-capabilities.js'
import { RemoteError } from './types.js'

const SQL_ACCEPTED: Promise<void> = Promise.resolve()

/**
 * Returns the error for a call on a remote database that its caller has closed.
 *
 * @internal
 */
export function closedDatabaseError(): RemoteError {
  return new RemoteError('TRANSPORT_ERROR', 'Transport is closed')
}

/**
 * Resolves once the server reports that it accepts SQL, and rejects when it refuses SQL or when `closed` aborts first.
 *
 * @param closed - The signal that aborts when the caller closes the remote database.
 * @param capabilities - The server's capability report.
 * @returns A promise that settles once the answer is known.
 * @internal
 */
export function sqlAccepted(closed: AbortSignal, capabilities: ServerCapabilityCheck): Promise<void> {
  if (closed.aborted) return Promise.reject(closedDatabaseError())
  if (capabilities.knownToAcceptSql?.() === true) return SQL_ACCEPTED
  return new Promise((resolve, reject) => {
    const refuse = (): void => reject(closedDatabaseError())
    closed.addEventListener('abort', refuse, { once: true })
    capabilities.assertSqlAccepted().then(
      () => {
        closed.removeEventListener('abort', refuse)
        resolve()
      },
      (err: unknown) => {
        closed.removeEventListener('abort', refuse)
        reject(err)
      },
    )
  })
}
