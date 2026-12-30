import type { ChangeLogFollower } from './cdc/change-log-followers.js'
import type { ChangeLogBound } from './cdc/change-log-holds.js'
import type { DatabaseChangeSignal } from './cdc/change-signal.js'
import type { ChangeTracker } from './cdc/change-tracker.js'
import { DatabaseBackups } from './database-backups.js'
import type { SQLiteConnection } from './driver/types.js'
import type { ChangeEvent } from './types.js'

/**
 * Gives an open database the calls through which the server's change feeds read its change log, maintain its change
 * log, and learn when it changes.
 *
 * Open a database through {@link Sirannon.open}, which returns a {@link Database} that extends this class.
 *
 * @public
 */
export class DatabaseChangeFeeds extends DatabaseBackups {
  /**
   * Executes a change-log maintenance write, such as storing device cursors, on
   * the shared writer connection under the writer lock, so that it queues behind
   * application writes and never contends with them for SQLite's write lock,
   * which would block the event loop for the `busy_timeout`. The write must add
   * nothing to the change log, because it does not fire the change signal.
   *
   * @internal
   */
  async runCdcMaintenance(op: (writer: SQLiteConnection) => Promise<unknown>): Promise<void> {
    if (this.closed) return
    const writes = this.runtime.replicationEngines.writes
    if (writes?.maintenance) {
      await writes.maintenance(op)
      return
    }
    await this.runtime.writerLock.runWithoutChangeSignal(() => op(this.runtime.pool.acquireWriter()))
  }

  /**
   * Checks that this node can run {@link DatabaseChangeFeeds.runCdcMaintenance} now, so that the server confirms a
   * device subscription only where the device's acknowledgements can move its cursor.
   *
   * Only the primary of a replication group that copies pages writes to the change log, so on any other node of such
   * a group this throws the error that a write to that node raises. On every other database it returns at once.
   *
   * @throws `STALE_PRIMARY` with the current primary in its details on a node that is not that group's primary, and
   * `AUTHORITY_LOST` while the primary has yet to prove its authority or the group upgrades to page replication.
   * @internal
   */
  async authorizeCdcMaintenance(): Promise<void> {
    this.ensureNotClosed()
    await this.runtime.replicationEngines.writes?.authorizeMaintenance?.()
  }

  /**
   * Registers a change feed that reads this database's change log through a separate tracker, so that a full copy
   * from the replication group stops the feed while it replaces the log, and moves the feed's cursor back to the last
   * change of the log that it installs when the cursor lies past that change.
   *
   * @param follower - The feed's tracker, with the calls that stop the feed and let it read again.
   * @returns A function that removes the registration.
   * @internal
   */
  followChangeLog(follower: ChangeLogFollower): () => void {
    return this.runtime.cdc.followChangeLog(follower)
  }

  /**
   * Reads the epoch that identifies this database's change log.
   * @returns The epoch that subscribers include in their cursors.
   * @internal
   */
  changeLogEpoch(): Promise<string> {
    return this.runtime.cdc.ensureEpoch()
  }

  /**
   * Runs a read of the change log on a reader connection, or on the writer under the writer lock while the database
   * has no reader or a key change has closed its readers, so that a change feed never makes a write wait.
   *
   * @param read - The read, which must not write.
   * @returns What `read` returns.
   * @internal
   */
  readChangeLog<T>(read: (conn: SQLiteConnection) => Promise<T>): Promise<T> {
    try {
      this.ensureNotClosed()
    } catch (err) {
      return Promise.reject(err)
    }
    return this.runtime.cdc.readChangeLog(read)
  }

  /**
   * Polls a change feed's tracker, and reports when the replication group deletes changes that this node has yet to
   * poll, which can happen while a replica is away for longer than the change log's retention.
   *
   * @param tracker - The feed's tracker.
   * @param onMissed - Called when the feed's subscribers have to read their data again.
   * @returns The changes that the log holds above the tracker's cursor.
   * @internal
   */
  async pollChangeLog(tracker: ChangeTracker, onMissed: () => void): Promise<ChangeEvent[]> {
    this.ensureNotClosed()
    return this.runtime.cdc.pollChangeLog(tracker, onMissed)
  }

  /**
   * Tells each subscription that has to read its table again to do so, because this node serves reads.
   *
   * @internal
   */
  noteReadsServed(): void {
    this.runtime.cdc.noteReadsServed()
  }

  /**
   * The signal that fires when this database may hold changes that a change feed has not read yet, after a write
   * through this database and after the driver reports a write to the file from any process.
   *
   * @internal
   */
  get changeSignal(): DatabaseChangeSignal {
    return this.runtime.cdc.changeSignal
  }

  /**
   * The shortest time between two reads of the change log, in milliseconds, which is the `cdcPollInterval` that this
   * database was opened with.
   *
   * @internal
   */
  get cdcPollInterval(): number {
    return this.runtime.cdc.pollInterval
  }

  /**
   * Keeps the changes that a reader outside this database has yet to read out of reach of pruning, and resolves once
   * no batch that started earlier can delete one of them.
   *
   * @param bound - Returns the highest sequence that pruning can delete, or `null` while the reader needs nothing kept.
   * @returns A function that releases the changes, which the reader calls once it has finished.
   * @internal
   */
  async holdChangeLog(bound: ChangeLogBound): Promise<() => void> {
    const release = this.runtime.retention.hold(bound)
    await this.runtime.retention.settle()
    return release
  }

  /**
   * Records that a reader or another node has read further in the change log, so that pruning can delete what it held.
   *
   * @internal
   */
  noteChangeLogProgress(): void {
    this.runtime.retention.noteProgress()
  }

  /**
   * Records that this node can write one version for each row, so that Sirannon converts the column versions that an
   * earlier release left in the file.
   *
   * @internal
   */
  noteRowVersionsAllowed(): void {
    this.runtime.retention.recheckColumnVersions()
  }

  /**
   * Records that a device acknowledged changes, so that pruning can delete what the device held and the retention of
   * the device's cursor starts.
   *
   * @internal
   */
  noteDeviceAcknowledgements(): void {
    this.runtime.retention.noteDeviceAcknowledgements()
  }

  /**
   * Waits for the batch of changes that pruning is deleting now, if any.
   *
   * @internal
   */
  settleChangeLogPruning(): Promise<void> {
    return this.runtime.retention.settle()
  }
}
