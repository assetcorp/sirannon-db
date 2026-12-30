import type { ConnectionPool } from '../connection-pool.js'
import type { DatabaseCdcController } from '../database-cdc.js'
import type { DatabaseFileSystem } from '../driver/file-system.js'
import type { SQLiteConnection, SQLiteDriver } from '../driver/types.js'
import { EncryptionError } from './errors.js'
import { readSchemaVersion } from './key-change-copy.js'
import { keyChangeAborted } from './key-change-round.js'

/**
 * Opens the pool's connections to the file that is now in place, and resumes change capture on them.
 *
 * @param pool - The database's pool.
 * @param cdc - The database's change capture.
 * @internal
 */
export async function reopenPool(pool: ConnectionPool, cdc: DatabaseCdcController): Promise<void> {
  await pool.reopen()
  cdc.resumeOnReopenedPool()
}

/**
 * Returns the error for a schema change that committed after the copy read the schema, which the new file lacks.
 *
 * @returns An `EncryptionError` with `ENCRYPTION_CHANGE_ABORTED`.
 * @internal
 */
export function schemaChangedDuringCopy(): EncryptionError {
  return keyChangeAborted(
    'The schema changed while the key change copied the database, so the new file would miss that change',
  )
}

/**
 * Throws when the writer's schema version differs from the version of the copied snapshot.
 *
 * @param writer - The original's writer, with writes held.
 * @param expected - The schema version of the snapshot.
 * @throws The error of {@link schemaChangedDuringCopy}.
 * @internal
 */
export async function assertSchemaUnchanged(writer: SQLiteConnection, expected: bigint): Promise<void> {
  if ((await readSchemaVersion(writer)) !== expected) throw schemaChangedDuringCopy()
}

/**
 * Copies the whole write-ahead log into the database file and empties the log.
 *
 * @param writer - The original's writer, with writes held and every reader closed.
 * @throws An `EncryptionError` with `ENCRYPTION_CHANGE_ABORTED` when another connection holds the log open.
 * @internal
 */
export async function checkpointTruncate(writer: SQLiteConnection): Promise<void> {
  const row = (await (await writer.prepare('PRAGMA main.wal_checkpoint(TRUNCATE)')).get()) as
    | Record<string, unknown>
    | undefined
  const busy = row === undefined ? 0 : Number(Object.values(row)[0])
  if (busy !== 0) {
    throw keyChangeAborted('Another connection held the write-ahead log open, so the key change could not empty it')
  }
}

/**
 * Returns the file operations that replacing a database file needs.
 *
 * @param driver - The database's driver.
 * @param path - The database's path.
 * @returns The driver's file operations.
 * @throws An `EncryptionError` with `ENCRYPTION_UNSUPPORTED` for an in-memory database, a URI path, and a driver
 * without file operations.
 * @internal
 */
export function requireFiles(driver: SQLiteDriver, path: string): DatabaseFileSystem {
  if (driver.files === undefined || path === ':memory:' || path === '' || path.startsWith('file:')) {
    throw new EncryptionError(
      'A key change needs a database file on a driver that supplies file operations',
      'ENCRYPTION_UNSUPPORTED',
    )
  }
  return driver.files
}
