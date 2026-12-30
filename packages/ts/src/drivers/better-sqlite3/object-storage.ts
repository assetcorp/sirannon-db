import type { StorageEngineFactory } from '../../core/storage/engine.js'
import type { SirannonSqliteFeature } from './sirannon-sqlite.js'

/**
 * The layer that object storage mode needs from Sirannon's SQLite build.
 *
 * @internal
 */
export const OBJECT_STORAGE_FEATURE: SirannonSqliteFeature = {
  option: 'objectStorage',
  code: 'STORAGE_UNSUPPORTED',
  description: 'layer for pages in an object store',
  presentIn: addon =>
    typeof (addon as { StoredPages?: unknown }).StoredPages === 'function' &&
    typeof addon.Database?.prototype?.bindStoredPages === 'function',
}

/**
 * A better-sqlite3 database from Sirannon's build, with the calls that connect it to the stored pages of its file.
 *
 * @internal
 */
export interface StoredPagesDatabase {
  bindStoredPages(): boolean
  readLocalPagesOnly(localOnly: boolean): boolean
}

/**
 * Connects a connection to the stored pages of its file, and changes nothing on a connection to an ordinary file.
 *
 * @param db - The connection, after it has its key.
 * @param localPagesOnly - `true` to fail a read of a page that the disk lacks, and `false` to wait for its fetch.
 * @internal
 */
export function bindStoredPages(db: StoredPagesDatabase, localPagesOnly: boolean): void {
  if (db.bindStoredPages() && localPagesOnly) db.readLocalPagesOnly(true)
}

/**
 * Returns the function that creates a registry's storage engine, and loads the engine on the first call.
 *
 * @param bindingPath - The path of a SQLite build that you compile, or `undefined` for the build in this platform's
 * package.
 * @returns The function.
 * @internal
 */
export function storageEngineFactory(bindingPath: string | undefined): StorageEngineFactory {
  return async (limits, writerThreads) => {
    const { createStorageEngine } = await import('../../storage/engine.js')
    return createStorageEngine(bindingPath, limits, writerThreads)
  }
}
