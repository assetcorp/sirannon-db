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

interface UploadStart {
  stopped: boolean
  done: Promise<boolean>
}

const uploadStarts = new WeakMap<ReplicationEngine, UploadStart>()

/**
 * Starts the uploads of a stored database whose engine belongs to no {@link ReplicationNode}. Each node of such a group
 * uploads its database under a separate name in the object store. Calls that overlap share one start of the uploads.
 *
 * @param engine - The engine, before it registers with its database.
 * @returns `null` for an engine without such uploads. For every other engine, the promise resolves to `false` when
 * {@link stopStandaloneUploads} stops the engine meanwhile, and rejects with `STORAGE_UNSUPPORTED` when the engine
 * writes through a connection that the caller opens, because only the connections of the database can fetch an absent
 * page.
 * @internal
 */
export function uploadStandalone(engine: ReplicationEngine): Promise<boolean> | null {
  if (engine.host || engine.database.groupStorage.storeName === null) return null
  const earlier = uploadStarts.get(engine)
  if (earlier && !earlier.stopped) return earlier.done
  const start: UploadStart = { stopped: false, done: Promise.resolve(false) }
  start.done = startUploads(engine, start, earlier).finally(() => {
    if (uploadStarts.get(engine) === start) uploadStarts.delete(engine)
  })
  uploadStarts.set(engine, start)
  return start.done
}

/**
 * Ends a start of an engine that waits for {@link uploadStandalone}, so that the engine stays stopped.
 *
 * @param engine - The engine.
 * @returns A promise that settles once the start ends.
 * @internal
 */
export async function stopStandaloneUploads(engine: ReplicationEngine): Promise<void> {
  const start = uploadStarts.get(engine)
  if (start === undefined) return
  start.stopped = true
  await start.done.catch(() => undefined)
}

async function startUploads(engine: ReplicationEngine, start: UploadStart, earlier?: UploadStart): Promise<boolean> {
  await earlier?.done.catch(() => undefined)
  if (start.stopped) return false
  const { groupStorage } = engine.database
  if (!engine.usesDatabaseWriter) {
    throw new StorageError(
      `Database '${engine.database.id}' is in object storage mode, so create its replication engine without a separate writer connection`,
      'STORAGE_UNSUPPORTED',
    )
  }
  await groupStorage.enter()
  groupStorage.member?.uploadAlone(!engine.isCoordinatorMode() && engine.config.topology.role !== 'primary')
  return !start.stopped
}
