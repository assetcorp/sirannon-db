import { DatabaseColumnQueries } from './database-column-queries.js'
import { SirannonError } from './errors.js'
import { StorageError } from './storage/errors.js'
import type { GroupStorage } from './storage/group.js'
import type { StorageHold, StorageOptions, StorageStatus } from './storage/types.js'

/**
 * Gives an open database the methods of object storage mode, in which an object store holds the whole database and the
 * local disk holds the pages in use.
 *
 * Open a database through {@link Sirannon.open}, which returns a {@link Database} that extends this class.
 *
 * @public
 */
export class DatabaseStorage extends DatabaseColumnQueries {
  /**
   * Returns how much of the database is in the object store and how much is on disk.
   *
   * @returns The status, or `null` for a database that is on the local disk alone.
   */
  storageStatus(): StorageStatus | null {
    this.ensureNotClosed()
    return this.runtime.storage.status()
  }

  /**
   * Moves the database into object storage mode or out of it, while the database stays open for reads and writes.
   *
   * For a move into the mode, the call resolves once the store holds every page. When the store fails during that move,
   * Sirannon keeps trying in the background, and you can repeat the call to wait for the end of the move. For a move out
   * of the mode, the call resolves once the local disk holds the database as one ordinary SQLite file, and the store
   * keeps its pieces until you delete them. For a database in the mode, pass the same store and the same name to change
   * the limits and the upload schedule.
   *
   * @param storage - The storage options, or `null` to move the database to the local disk alone.
   * @returns The status after the change, or `null` after a move out of the mode.
   * @throws A `StorageError` with `STORAGE_CONFLICT` during another move, when the store holds another database under the
   * name, or when a database in the mode receives another store or another name, with `INVALID_STORAGE` for an invalid option, with `STORAGE_UNSUPPORTED` when the driver has no object
   * storage mode, and with `STORAGE_UNAVAILABLE` when the store fails.
   */
  async changeStorage(storage: StorageOptions | null): Promise<StorageStatus | null> {
    this.ensureWritable()
    this.ensureOutsideTransaction()
    return this.runtime.storageMover.change(storage)
  }

  /**
   * Uploads every write that waits on disk, and resolves once the object store holds all of them.
   *
   * @throws A `StorageError` with `STORAGE_UNSUPPORTED` for a database that is on the local disk alone, and with
   * `STORAGE_UNAVAILABLE` when the store fails.
   */
  async uploadToStorage(): Promise<void> {
    this.ensureWritable()
    this.ensureOutsideTransaction()
    await this.runtime.storage.requireStored().upload()
  }

  /**
   * Uploads the waiting writes and keeps every piece of that state in the store until the hold ends, so that you can
   * copy the pieces to another name or to another store.
   *
   * Copy each piece under the same index and the root piece after all others. You can then open the copy as a separate
   * database, through a `storage` option with the name of the copy.
   *
   * @param options - `expiresInMs` is the time after which the hold ends without a release, in milliseconds.
   * @returns The hold, with the index and the length of every piece to copy.
   * @throws A `StorageError` with `INVALID_STORAGE` when `expiresInMs` is not a positive safe integer.
   */
  async holdStorage(options: { expiresInMs: number }): Promise<StorageHold> {
    this.ensureWritable()
    this.ensureOutsideTransaction()
    const expiresInMs = options?.expiresInMs
    const expiresAt = Date.now() + expiresInMs
    if (!Number.isSafeInteger(expiresInMs) || expiresInMs < 1 || !Number.isSafeInteger(expiresAt)) {
      throw new StorageError('expiresInMs must be a positive safe integer', 'INVALID_STORAGE')
    }
    return this.runtime.storage.requireStored().hold(expiresAt)
  }

  /**
   * Ends a hold before its time, so that Sirannon can delete the pieces that no later state uses.
   *
   * @param holdId - The `id` of the hold.
   */
  async releaseStorageHold(holdId: string): Promise<void> {
    this.ensureWritable()
    this.ensureOutsideTransaction()
    await this.runtime.storage.requireStored().releaseHold(holdId)
  }

  /**
   * Removes the uploaded pages from disk. A later read fetches the pages that it needs again.
   *
   * @returns The number of bytes that the removal frees.
   */
  async clearStorageCache(): Promise<number> {
    this.ensureNotClosed()
    return this.runtime.storage.clearCache()
  }

  /**
   * Waits until the object store holds the committed writes of a primary, when the storage options ask for it.
   *
   * @returns A promise that rejects when another node is the primary, or `undefined` for an ordinary database.
   * @internal
   */
  confirmPrimaryWrite(): Promise<void> | undefined {
    return this.runtime.storage.admission?.confirmWrite(true)
  }

  /**
   * Returns the object storage mode of this database for its replication group.
   *
   * @internal
   */
  get groupStorage(): GroupStorage {
    const { pool, storage, storageMover } = this.runtime
    return {
      get removals() {
        return storage.removals
      },
      read: async work => {
        if (pool.suspended) return false
        await pool.withReader(work)
        return true
      },
      get storeName() {
        return storage.storeName
      },
      get member() {
        return storage.member
      },
      get uploadPlan() {
        return storage.uploadPlan
      },
      enter: entry => storageMover.enterGroup(entry),
      openCopy: root => storage.openCopy(root),
      replaceFile: sourcePath => storage.replaceFile(sourcePath),
      isSupersededAt: error => storage.isSupersededAt(error),
      discardOnClose: () => storage.requireStored().discardOnClose(),
      onChange: storage.onChange,
    }
  }

  private ensureOutsideTransaction(): void {
    this.ensureWriterCanWait()
    if (this.runtime.writerLock.isHeld()) {
      throw new SirannonError(
        'This call waits for the writer, so make it after the transaction callback returns',
        'WRITER_HELD_BY_CALLBACK',
      )
    }
  }
}
