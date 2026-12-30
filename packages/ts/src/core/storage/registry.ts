import type { SQLiteDriver } from '../driver/types.js'
import type { StorageEngine } from './engine.js'
import { StorageError } from './errors.js'
import type { StorageLimits } from './types.js'

/**
 * Holds the storage engine that the databases of one registry share, and creates it when the first of them needs it.
 *
 * @internal
 */
export class StorageRegistry {
  private engine: Promise<StorageEngine> | null = null

  /**
   * @param driver - The driver of the registry.
   * @param limits - The storage limits of the registry.
   * @param writerThreads - The number of threads that writers share, or `undefined` for the default.
   */
  constructor(
    private readonly driver: SQLiteDriver,
    private readonly limits?: StorageLimits,
    private readonly writerThreads?: number,
  ) {}

  /**
   * Returns the engine. When its creation fails, the next call tries again.
   *
   * @returns The engine.
   * @throws A `StorageError` with `STORAGE_UNSUPPORTED` when the driver has no storage engine, and with
   * `INVALID_STORAGE` when a storage limit is invalid.
   */
  get(): Promise<StorageEngine> {
    if (this.engine !== null) return this.engine
    if (this.driver.createStorageEngine === undefined) {
      return Promise.reject(
        new StorageError(
          'Object storage mode needs the better-sqlite3 driver with its option on: betterSqlite3({ objectStorage: true })',
          'STORAGE_UNSUPPORTED',
        ),
      )
    }
    const engine = this.driver.createStorageEngine(this.limits, this.writerThreads)
    this.engine = engine
    engine.catch(() => {
      if (this.engine === engine) this.engine = null
    })
    return engine
  }

  /**
   * Removes the uploaded pages of one database from disk, whether the database is open or closed.
   *
   * @param path - The path of the database file.
   * @returns The number of bytes that the removal frees.
   */
  async clearCache(path: string): Promise<number> {
    return (await this.get()).clearCache(path)
  }

  /**
   * Releases the files of a closed database, so that a restore can replace them.
   *
   * @param path - The path of the database file.
   */
  async releaseFiles(path: string): Promise<void> {
    await (await this.engine)?.releaseFiles(path)
  }

  /** Uploads the pages that wait in closed databases, then releases every file. */
  async close(): Promise<void> {
    const engine = await this.engine?.catch(() => null)
    await engine?.close()
  }
}
