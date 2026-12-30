import type { SQLiteConnection } from '../../core/driver/types.js'
import { StorageError } from '../../core/storage/errors.js'
import type { ReplicationEngine } from './engine.js'

/**
 * Returns the function that opens a connection for the full copy that a replica requests.
 *
 * @param engine - The engine that sends the copy.
 * @returns The function from the engine's configuration. A stored database without one gets a function that opens the
 * connection through the storage engine, and an ordinary database gets `undefined`.
 * @internal
 */
export function snapshotOpener(engine: ReplicationEngine): (() => Promise<SQLiteConnection>) | undefined {
  const { database, snapshotConnectionFactory } = engine
  if (snapshotConnectionFactory || database.groupStorage.member === null) return snapshotConnectionFactory
  return () => database.openFileConnection({ readonly: true })
}

/**
 * Starts the uploads of a stored database whose engine belongs to no {@link ReplicationNode}. Each node of such a group
 * uploads its database under a separate name in the object store.
 *
 * @param engine - The engine, before it registers with its database.
 * @throws A `StorageError` with `STORAGE_UNSUPPORTED` when the engine writes through a connection that the caller
 * opens, because only the connections of the database can fetch an absent page.
 * @internal
 */
export async function uploadStandalone(engine: ReplicationEngine): Promise<void> {
  const { groupStorage } = engine.database
  if (engine.host || groupStorage.storeName === null) return
  if (!engine.usesDatabaseWriter) {
    throw new StorageError(
      `Database '${engine.database.id}' is in object storage mode, so create its replication engine without a separate writer connection`,
      'STORAGE_UNSUPPORTED',
    )
  }
  await groupStorage.enter()
  groupStorage.member?.uploadAlone(!engine.isCoordinatorMode() && engine.config.topology.role !== 'primary')
}
