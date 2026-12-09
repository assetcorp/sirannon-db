import { EncryptionError } from '../encryption/errors.js'
import { SirannonError } from '../errors.js'

/**
 * The codes of the errors that a compaction raises.
 *
 * @public
 */
export type CompactionErrorCode = 'COMPACTION_UNSUPPORTED' | 'COMPACTION_IN_PROGRESS' | 'COMPACTION_ABORTED'

/**
 * Thrown when a database cannot be compacted, or when a compaction stops before it replaces the database file.
 *
 * @public
 */
export class CompactionError extends SirannonError {
  /**
   * Returns an error with a compaction code, and the failure that caused it when there is one.
   *
   * @param message - What failed.
   * @param code - The machine-readable code.
   * @param cause - The failure that caused this error.
   */
  constructor(message: string, code: CompactionErrorCode, cause?: unknown) {
    super(message, code)
    this.name = 'CompactionError'
    if (cause !== undefined) {
      Object.defineProperty(this, 'cause', { value: cause, enumerable: false, writable: true, configurable: true })
    }
  }
}

const COMPACTION_CODES: ReadonlyMap<string, CompactionErrorCode> = new Map([
  ['ENCRYPTION_CHANGE_ABORTED', 'COMPACTION_ABORTED'],
  ['ENCRYPTION_UNSUPPORTED', 'COMPACTION_UNSUPPORTED'],
])

/**
 * Returns the error that a compaction raises for an error from the copy that it shares with a key change: a
 * {@link CompactionError} in place of an `EncryptionError` that stops the copy or finds it unsupported, and any
 * other error unchanged.
 *
 * @param err - The error that the copy raised.
 * @returns The error for the caller of `compact`.
 * @internal
 */
export function asCompactionError(err: unknown): unknown {
  if (!(err instanceof EncryptionError)) return err
  const code = COMPACTION_CODES.get(err.code)
  if (code === undefined) return err
  const message = err.message.replaceAll('A key change', 'A compaction').replaceAll('key change', 'compaction')
  return new CompactionError(message, code, (err as Error & { cause?: unknown }).cause)
}
