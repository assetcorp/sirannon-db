import { StorageError } from '../core/storage/errors.js'
import type { StorageStatus } from '../core/storage/types.js'

type Failure = NonNullable<StorageStatus['lastError']>

/**
 * Returns the code, the message, and the time of a failure of the store.
 *
 * @param err - The failure.
 * @returns The description, with `STORAGE_UNAVAILABLE` for an error without a code.
 * @internal
 */
export function describeFailure(err: unknown): Failure {
  const { code } = (err ?? {}) as { code?: unknown }
  return {
    code: typeof code === 'string' ? code : 'STORAGE_UNAVAILABLE',
    message: err instanceof Error ? err.message : String(err),
    at: Date.now(),
  }
}

/**
 * Returns the error of a write that the local disk holds while the object store does not confirm it.
 *
 * @param err - The failure of the upload.
 * @returns The error, with `STORAGE_CONFLICT` when another process writes to the same stored database.
 * @internal
 */
export function unconfirmedWrite(err: unknown): StorageError {
  const { code, message } = describeFailure(err)
  return new StorageError(
    `The local disk holds this write, but the object store does not confirm it: ${message}`,
    code === 'STORAGE_CONFLICT' ? 'STORAGE_CONFLICT' : 'STORAGE_UNAVAILABLE',
    err,
  )
}

/**
 * Keeps the last failure of the fetches and of the uploads of one database until a later one succeeds.
 *
 * @internal
 */
export class FailureLog {
  private fetch: Failure | null = null
  private upload: Failure | null = null

  /**
   * Records how a fetch ends.
   *
   * @param failure - The failure, or `null` after a success.
   */
  noteFetch(failure: unknown): void {
    this.fetch = failure === null ? null : describeFailure(failure)
  }

  /**
   * Records how an upload ends.
   *
   * @param failure - The failure, or `null` after a success.
   */
  noteUpload(failure: unknown): void {
    this.upload = failure === null ? null : describeFailure(failure)
  }

  /** The message of the last failure of a fetch, or `null` when the last fetch succeeds. */
  get lastFetch(): string | null {
    return this.fetch?.message ?? null
  }

  /** The newest failure, or `undefined` when the last fetch and the last upload succeed. */
  get latest(): Failure | undefined {
    if (this.fetch === null || this.upload === null) return this.fetch ?? this.upload ?? undefined
    return this.fetch.at > this.upload.at ? this.fetch : this.upload
  }
}
