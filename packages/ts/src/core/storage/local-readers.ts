import { ConnectionPool } from '../connection-pool.js'
import type { SQLiteDriver } from '../driver/types.js'
import type { DatabaseFileConnections } from '../file-connections.js'

/**
 * The settings with which {@link openLocalPageReaders} opens its readers.
 *
 * @internal
 */
export interface LocalReaderSettings {
  driver: SQLiteDriver
  path: string
  fileConnections: DatabaseFileConnections
  readPoolSize?: number
  connectionIdleTimeout?: number
}

/**
 * Opens readers of a stored database that use only the pages on disk. A read that needs an absent page fails with
 * `STORAGE_PAGE_ABSENT`.
 *
 * @param settings - The driver, the path, and the limits of the pool.
 * @returns The readers.
 * @internal
 */
export function openLocalPageReaders(settings: LocalReaderSettings): Promise<ConnectionPool> {
  const { driver, path, fileConnections, readPoolSize, connectionIdleTimeout } = settings
  return ConnectionPool.create({
    driver: {
      ...driver,
      open: (_path, options) => fileConnections.open({ ...options, localPagesOnly: true }),
    },
    path,
    readOnly: true,
    readPoolSize,
    connectionIdleTimeout,
  })
}
