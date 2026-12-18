import { lstat } from 'node:fs/promises'
import type { Database } from '../core/database.js'
import type { SQLiteConnection } from '../core/driver/types.js'
import { ensureLocalRolledBackChangesTable } from '../core/system-catalog/local-rolled-back-changes-table.js'

const storeQueues = new WeakMap<Database, Promise<unknown>>()

/**
 * Returns the path of the store that keeps a node's rolled-back changes outside the replicated database from feature
 * level 6.
 *
 * @param databasePath - The path of the replicated database.
 * @returns The path of the store, next to the database.
 * @internal
 */
export function localRolledBackChangesPath(databasePath: string): string {
  return `${databasePath}.rolled-back-changes`
}

async function storeExists(path: string): Promise<boolean> {
  try {
    return (await lstat(path)).isFile()
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return false
    throw error
  }
}

/**
 * Opens the store that keeps a node's rolled-back changes, under the database's key, after every earlier operation on
 * that store has finished, and closes it once the work settles.
 *
 * @param database - The replicated database that the store belongs to.
 * @param create - Whether to create a missing store, or skip the work and return undefined.
 * @param work - The work to perform on the store.
 * @returns What the work returns, or undefined when the store is missing and `create` is false.
 * @internal
 */
export function withLocalRolledBackChanges<T>(
  database: Database,
  create: boolean,
  work: (store: SQLiteConnection) => Promise<T>,
): Promise<T | undefined> {
  const path = localRolledBackChangesPath(database.path)
  const run = (storeQueues.get(database) ?? Promise.resolve()).then(async () => {
    if (!create && !(await storeExists(path))) return undefined
    const store = await database.openReplicationSnapshot(path)
    try {
      await ensureLocalRolledBackChangesTable(store)
      return await work(store)
    } finally {
      await store.close()
    }
  })
  storeQueues.set(
    database,
    run.catch(() => undefined),
  )
  return run
}
