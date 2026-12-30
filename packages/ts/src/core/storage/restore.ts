import type { SQLiteDriver } from '../driver/types.js'
import type { StoredDatabaseRequest } from './engine.js'
import type { StorageError } from './errors.js'

/**
 * The settings with which a storage engine starts a restore.
 *
 * @internal
 */
export interface StoredRestoreRequest extends Omit<StoredDatabaseRequest, 'moveStoreCopy'> {
  /** The length of the full copy that the restore starts from. */
  copyBytes: number
  /** Whether the restore can replace a database that the store holds under the same name. */
  replacesExisting: boolean
}

/**
 * A database that a restore builds in an object store. The database that it replaces is complete, on disk and in the
 * store, until {@link StoredRestore.publish}.
 *
 * @internal
 */
export interface StoredRestore {
  /** The path of the file that the restore builds, which holds only the pages in use. */
  readonly path: string
  /** The driver that opens that file once {@link StoredRestore.finishCopy} resolves. */
  readonly driver: SQLiteDriver
  /** The failure that ends the uploads, or `null` while they proceed. */
  readonly failure: StorageError | null
  /**
   * Stores the next bytes of the full copy.
   *
   * @param bytes - The bytes, which the caller can change once the promise resolves.
   */
  addToCopy(bytes: Uint8Array): Promise<void>
  /** Completes the full copy, and starts to upload every later write to the file. */
  finishCopy(): Promise<void>
  /** Makes the restored database the one at the path and in the store, once the caller closes every connection to it. */
  publish(): Promise<void>
  /** Deletes what the restore stores, unless the store holds the whole database. */
  discard(): Promise<void>
}
