import type { SQLiteDriver } from '../driver/types.js'
import { SirannonError } from '../errors.js'
import type { BackupCycleOptions } from './cycle-options.js'
import type { BackupDestination } from './destination.js'
import { assertDeadline } from './destination-deadline.js'

/** The destination and chain name under which Sirannon stores one database's backups, with the directory where it stages each capture.
 * @public
 */
export interface BackupChainLocation {
  /** The destination that Sirannon sends the backup pieces and chain records to. */
  destination: BackupDestination
  /** The name that Sirannon lists this database's chains under at the destination. */
  chainName: string
  /** The directory where the backup cycle writes each capture before it sends that capture to the destination. */
  stagingDir: string
  /** The deadline, in milliseconds, that the operator set on each call to the destination, when the operator set one. */
  destinationTimeoutMs?: number
}

/**
 * Throws `BACKUP_UNSUPPORTED` when the backup cycle cannot capture this
 * database's change log, because the driver has no backup engine, the database
 * is in memory, or write-ahead logging is off, and throws `BACKUP_ERROR` when
 * the destination deadline in the cycle options is one that no timer can hold.
 * Sirannon calls this before it opens any connection, so that the operator
 * sees the error at open and not at the first capture, and so that a refused
 * open leaves no connection to the file behind.
 *
 * @param driver - The driver that opens the database.
 * @param id - The database identifier, which the error message includes.
 * @param path - The path of the database file, or `':memory:'`.
 * @param walMode - Whether the database uses write-ahead logging.
 * @param cycle - The backup cycle options that the database opens with.
 *
 * @internal
 */
export function assertChangeLogCaptureSupported(
  driver: SQLiteDriver,
  id: string,
  path: string,
  walMode: boolean,
  cycle: BackupCycleOptions,
): void {
  if (cycle.destinationTimeoutMs !== undefined) assertDeadline(cycle.destinationTimeoutMs, 'The destination deadline')
  if (!driver.createBackupEngine) {
    throw new SirannonError(
      `Database '${id}' asks for backups and this driver provides no backup engine`,
      'BACKUP_UNSUPPORTED',
    )
  }
  if (!walMode || path === ':memory:') {
    throw new SirannonError(
      `Database '${id}' captures its change log from SQLite's write-ahead log, which needs a database file in write-ahead logging mode`,
      'BACKUP_UNSUPPORTED',
    )
  }
}
