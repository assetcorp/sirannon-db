import type { SQLiteDriver } from '../driver/types.js'
import { moveLocalStoreCopy } from '../encryption/key-change-store.js'
import type { EncryptionKeyring } from '../encryption/keyring.js'
import type { StoredDatabaseRequest } from './engine.js'
import type { StorageRegistry } from './registry.js'
import type { StorageOptions } from './types.js'

/**
 * What {@link DatabaseStorageController} needs to open one database.
 *
 * @internal
 */
export interface DatabaseStorageRequest {
  id: string
  path: string
  /** The driver of the registry. */
  driver: SQLiteDriver
  registry: StorageRegistry
  keyring: EncryptionKeyring
  /** Whether the controller closes the registry with the database. */
  ownsRegistry: boolean
  /** Whether the database uses the write-ahead log. */
  walMode: boolean
  /** Whether the database belongs to a replication group, which chooses the node that uploads it. */
  replicated: boolean
}

/**
 * Returns the settings with which the storage engine opens a database.
 *
 * @param request - The database.
 * @param options - The storage options.
 * @returns The settings.
 * @internal
 */
export function storedRequestFor(request: DatabaseStorageRequest, options: StorageOptions): StoredDatabaseRequest {
  const { id, path, driver, keyring, replicated } = request
  return {
    id,
    path,
    options,
    driver,
    waitsForGroup: replicated,
    ...(keyring.encrypted ? { encryptionKey: () => keyring.freshKeyBytes() } : {}),
    moveStoreCopy: async () => {
      if (driver.files !== undefined) await moveLocalStoreCopy(driver.files, path)
    },
  }
}
