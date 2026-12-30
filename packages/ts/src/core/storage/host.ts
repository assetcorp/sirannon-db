import type { ConnectionPool } from '../connection-pool.js'
import type { DatabaseFileConnections } from '../file-connections.js'
import type { WriterLock } from '../writer-lock.js'
import type { DatabaseStorageController } from './controller.js'
import type { StorageHost } from './engine.js'

/**
 * The parts of an open database that {@link storageHostFor} connects to the storage engine.
 *
 * @internal
 */
export interface StorageHostParts {
  storage: DatabaseStorageController
  pool: ConnectionPool
  writerLock: WriterLock
  fileConnections: DatabaseFileConnections
  /** Whether a continuous backup captures the write-ahead log of the database. */
  capturesLog: boolean
}

/**
 * Returns what the storage engine needs from an open database.
 *
 * @param parts - The parts of the database.
 * @returns The host.
 * @internal
 */
export function storageHostFor(parts: StorageHostParts): StorageHost {
  const { storage, pool, writerLock, fileConnections, capturesLog } = parts
  return {
    withWriter: operation =>
      writerLock.detached(() => writerLock.runWithoutChangeSignal(() => operation(pool.acquireWriter()))),
    openReader: () => fileConnections.open({ readonly: true, walMode: false }),
    onWrite: storage.onWrite,
    keepsLog: capturesLog,
  }
}
