import type { ConnectionPool } from '../connection-pool.js'
import type { DatabaseBackupController } from '../database-backup.js'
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
  /** The backups of a database that captures its write-ahead log, and `null` for any other database. */
  logCapture: Pick<DatabaseBackupController, 'captureLog'> | null
}

/**
 * Returns what the storage engine needs from an open database.
 *
 * @param parts - The parts of the database.
 * @returns The host.
 * @internal
 */
export function storageHostFor(parts: StorageHostParts): StorageHost {
  const { storage, pool, writerLock, fileConnections, logCapture } = parts
  return {
    withWriter: operation =>
      writerLock.detached(() => writerLock.runWithoutChangeSignal(() => operation(pool.acquireWriter()))),
    openReader: () => fileConnections.open({ readonly: true, walMode: false }),
    onWrite: storage.onWrite,
    ...(logCapture && {
      captureLog: whenEmptied => writerLock.detached(() => logCapture.captureLog(whenEmptied)),
    }),
  }
}
