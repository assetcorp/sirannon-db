import { SirannonError } from '../errors.js'

/**
 * The codes of the errors that object storage mode raises.
 *
 * @public
 */
export type StorageErrorCode =
  | 'INVALID_STORAGE'
  | 'STORAGE_REQUIRED'
  | 'STORAGE_UNSUPPORTED'
  | 'STORAGE_UNAVAILABLE'
  | 'STORAGE_CORRUPT'
  | 'STORAGE_PENDING_LIMIT'
  | 'STORAGE_CONFLICT'
  | 'STORAGE_PAGE_ABSENT'

/**
 * Thrown when a database in object storage mode cannot open, read, write, or upload.
 *
 * @public
 */
export class StorageError extends SirannonError {
  /**
   * Returns an error with a storage code, and the failure behind it when there is one.
   *
   * @param message - What failed.
   * @param code - The machine-readable code.
   * @param cause - The failure behind this error, such as the error from the store.
   */
  constructor(message: string, code: StorageErrorCode, cause?: unknown) {
    super(message, code)
    this.name = 'StorageError'
    if (cause !== undefined) {
      Object.defineProperty(this, 'cause', { value: cause, enumerable: false, writable: true, configurable: true })
    }
  }
}
