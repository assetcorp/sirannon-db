import type { Database } from './database.js'
import { SirannonError } from './errors.js'
import type { StorageRegistry } from './storage/registry.js'

const PARALLEL_STORED_CLOSES = 16

/**
 * Closes every database in a registry and empties it. When one close fails, the function records the error and
 * closes the rest.
 *
 * The close of a database in object storage mode waits for an upload, so 16 of those closes can proceed together.
 *
 * @param databases - The registry's open databases, which this function empties once every close returns.
 * @param storage - The storage engine of the registry, which this function closes after the databases.
 * @throws A `SHUTDOWN_ERROR` that gives the number of failures.
 *
 * @internal
 */
export async function closeEveryDatabase(databases: Map<string, Database>, storage: StorageRegistry): Promise<void> {
  const errors: unknown[] = []
  const collect = async (close: () => Promise<void>): Promise<void> => {
    try {
      await close()
    } catch (err) {
      errors.push(err)
    }
  }

  const stored: Database[] = []
  for (const database of [...databases.values()]) {
    if (!database.closed && database.storageStatus() !== null) stored.push(database)
    else await collect(() => database.close())
  }

  const closeNext = async (): Promise<void> => {
    for (let next = stored.pop(); next !== undefined; next = stored.pop()) {
      const database = next
      await collect(() => database.close())
    }
  }
  await Promise.all(Array.from({ length: Math.min(PARALLEL_STORED_CLOSES, stored.length) }, closeNext))
  await collect(() => storage.close())

  databases.clear()

  if (errors.length > 0) {
    throw new SirannonError(`Shutdown completed with ${errors.length} error(s)`, 'SHUTDOWN_ERROR')
  }
}
