import type { SQLiteDriver } from '../driver/types.js'
import type { StoredDatabase } from './engine.js'

/**
 * Returns a driver that opens one database through the storage engine while the database is in object storage mode, and
 * opens every other file through the driver of the registry.
 *
 * @param base - The driver of the registry.
 * @param storedAt - Returns the stored database at a path, or `null` for an ordinary file.
 * @returns The driver.
 * @internal
 */
export function switchableDriver(
  base: SQLiteDriver,
  storedAt: (path: string) => Pick<StoredDatabase, 'driver' | 'path'> | null,
): SQLiteDriver {
  const { startWriterHost, watchDatabaseFile } = base
  return {
    ...base,
    open: (path, options) => {
      const stored = storedAt(path)
      return stored === null ? base.open(path, options) : stored.driver.open(stored.path, options)
    },
    ...(startWriterHost && {
      startWriterHost: (path, options, hostOptions) => {
        const stored = storedAt(path)
        return stored?.driver.startWriterHost
          ? stored.driver.startWriterHost(stored.path, options, hostOptions)
          : startWriterHost.call(base, path, options, hostOptions)
      },
    }),
    ...(watchDatabaseFile && {
      watchDatabaseFile: (path, onChange, onLost) => {
        const stored = storedAt(path)
        return stored?.driver.watchDatabaseFile
          ? stored.driver.watchDatabaseFile(stored.path, onChange, onLost)
          : watchDatabaseFile.call(base, path, onChange, onLost)
      },
    }),
  }
}
