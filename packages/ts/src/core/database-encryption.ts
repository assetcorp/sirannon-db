import type { CompactionResult } from './compaction/types.js'
import { DatabaseChangeFeeds } from './database-change-feeds.js'
import type { OpenOptions, SQLiteConnection, SQLiteDriver } from './driver/types.js'
import type { EncryptionChange, EncryptionStatus } from './encryption/types.js'
import type { FileConnectionHolder } from './file-connections.js'
import type { ReplicatedWrites } from './replication-engines.js'

/**
 * Gives an open database its encryption methods: the status of its key, and the key change that encrypts it, gives it
 * a new key, or removes encryption while it stays open.
 *
 * Open a database through {@link Sirannon.open}, which returns a {@link Database} that extends this class.
 *
 * @public
 */
export class DatabaseEncryption extends DatabaseChangeFeeds {
  /**
   * Returns whether the database file holds ciphertext, the version of the encryption engine, the identifier that
   * came with the current key, the time of the last finished key change, and the progress of the current or last
   * key change. The status never contains a key.
   *
   * @returns The encryption status.
   */
  async encryptionStatus(): Promise<EncryptionStatus> {
    this.ensureNotClosed()
    return this.runtime.encryption.status()
  }

  /**
   * Encrypts a plaintext database, gives an encrypted one a new key, or, with `key` set to `null`, stores it as
   * plaintext, while the database stays open for reads and writes.
   *
   * Sirannon copies a snapshot to a new file under the target key, applies the writes committed since the snapshot in
   * rounds, holds writes only for the last round, and then replaces the file. Until the replacement, the database
   * keeps its current key. After it, every connection opens under the new key, so open the database under that key
   * from then on. When the database captures backups, the next capture starts a new chain with a full copy under the
   * new key.
   *
   * On the Expo driver, the change needs expo-file-system 19.0.0 or later. Once an app has called this method, keep
   * expo-file-system 19.0.0 or later installed in every later build, because the open that recovers from an
   * interrupted change reads the files beside the database through it. Without it, the open cannot see that a change
   * stopped part way.
   *
   * @param change - The function that returns the target key, or `null` to remove encryption.
   * @returns The encryption status once the change ends.
   * @throws An `EncryptionError` with `ENCRYPTION_UNSUPPORTED` on an Expo app without expo-file-system 19.0.0 or
   * later, before the change writes any file, with `ENCRYPTION_CHANGE_IN_PROGRESS` while another change runs, or with
   * `ENCRYPTION_CHANGE_ABORTED` when a schema change or a write that the change cannot apply exactly stops it, which
   * leaves the database under its current key, `READ_ONLY` on a read-only database, and a `ReplicationError` with
   * `REPLICATION_ACTIVE` while a replication engine writes to the database, which the caller stops before the change
   * and starts again afterwards.
   */
  async changeEncryption(change: EncryptionChange): Promise<EncryptionStatus> {
    this.ensureOpen()
    this.ensureWriterCanWait()
    return this.runtime.encryption.changeKey(change)
  }

  /**
   * Shrinks the database file to the pages that hold data, while the database stays open for reads and writes, and
   * keeps the rowid of every row, which a plain `VACUUM` can change.
   *
   * Sirannon copies the database the way {@link DatabaseEncryption.changeEncryption} does, under the current key, and
   * then replaces the file. When the database captures backups, the next capture starts a new chain. Compaction needs
   * the better-sqlite3 or Expo driver and a database file on disk.
   *
   * Before the copy, Sirannon converts the write times that version 0.5.8 and earlier releases kept for each column, and
   * removes those of deleted rows, so compact a database once after you upgrade it to get that space back. In a group
   * with page replication, Sirannon can convert them once you raise the group to feature level 7.
   *
   * From feature level 6, call this once on the live primary. Replicas keep confirming writes while they copy the
   * smaller file. The call waits for them to switch files. At feature level 5, stop the engine on each node in turn
   * before compacting it.
   *
   * @returns The database size in bytes before the copy and after the replacement.
   * @throws A `CompactionError` with `COMPACTION_UNSUPPORTED` for an in-memory database, a URI path, or a driver that
   * cannot replace the file, with `COMPACTION_IN_PROGRESS` while another compaction runs, or with
   * `COMPACTION_ABORTED` when a schema change or a write that the compaction cannot apply exactly stops it, which
   * leaves the file unchanged, an `EncryptionError` with `ENCRYPTION_CHANGE_IN_PROGRESS` while a key change runs,
   * `READ_ONLY` on a read-only database, and a `ReplicationError` with `REPLICATION_ACTIVE` on a live replica or
   * a live primary below feature level 6.
   */
  async compact(): Promise<CompactionResult> {
    this.ensureOpen()
    this.ensureWriterCanWait()
    return this.runtime.encryption.compact()
  }

  /**
   * Returns the driver that applies this database's connection settings during a restore.
   *
   * @returns The driver for this database.
   * @internal
   */
  get fileDriver(): SQLiteDriver {
    return this.runtime.driver
  }

  /**
   * Opens a connection to this database's file beyond the pool, under the database's current key, which waits while
   * a key change or a compaction replaces the file. The caller closes the connection.
   *
   * @param options - The open settings, without a key.
   * @returns The connection.
   * @internal
   */
  openFileConnection(options: OpenOptions): Promise<SQLiteConnection> {
    this.ensureNotClosed()
    return this.runtime.fileConnections.open(options)
  }

  /**
   * Opens a private snapshot under the database key.
   * @param path - The path of the copy.
   * @param readonly - Set this to verify the incoming file on a separate worker.
   * @returns The connection that the caller closes before it moves or removes the copy.
   * @internal
   */
  openReplicationSnapshot(path: string, readonly = false): Promise<SQLiteConnection> {
    this.ensureNotClosed()
    return this.runtime.fileConnections.open({ readonly, walMode: !readonly, synchronous: 'full' }, path)
  }

  /**
   * Registers a part of the server that keeps a connection from {@link DatabaseEncryption.openFileConnection} open
   * between calls, so that a key change or a compaction can close it before it replaces the file and reopen it
   * afterwards.
   *
   * @param holder - The release and reopen calls.
   * @returns A function that removes the registration.
   * @internal
   */
  holdFileConnection(holder: FileConnectionHolder): () => void {
    return this.runtime.fileConnections.hold(holder)
  }

  /**
   * Returns whether the database file opens under a key, which a replication engine announces to its peers. A key
   * change can alter it only while no engine runs, so the value holds for an engine's whole run.
   *
   * @returns `true` for an encrypted database.
   * @internal
   */
  get encryptedFile(): boolean {
    return this.runtime.encryption.encrypted
  }

  /**
   * Registers the engine so that the database can coordinate live compaction and refuse unsafe file replacements.
   *
   * @param writes - The operations that the group handles for the database.
   * @param pooled - Whether the group borrows the registry writer.
   * @returns A function that removes the record, which the engine calls when it stops.
   * @throws `ENCRYPTION_CHANGE_IN_PROGRESS` while a key change runs, `COMPACTION_IN_PROGRESS` while a compaction runs,
   * and `DATABASE_CLOSED` on a closed database.
   * @internal
   */
  registerReplicationEngine(writes?: ReplicatedWrites, pooled = false): () => void {
    this.ensureNotClosed()
    return this.runtime.replicationEngines.register(writes, pooled)
  }

  /** Admits this database's backups under its replication node's concurrency limit.
   * @param limit - Schedules a backup when a slot is available.
   * @param phase - The fraction of the interval before the first repeating backup.
   * @internal
   */
  shareBackupLimit(limit: <T>(work: () => Promise<T>) => Promise<T>, phase: number): void {
    this.runtime.backups.share(limit, phase)
  }

  /**
   * Returns the database's change tracker for an attached replication group.
   * @internal
   */
  get replicationTracker() {
    return this.runtime.cdc.ensure().tracker
  }

  /** Executes replication work on the registry writer under the database's write gate and lock.
   * @param operation - The work that uses the writer while the lock is held.
   * @returns The value that the work returns.
   * @internal
   */
  withReplicationWriter<T>(operation: (writer: SQLiteConnection) => Promise<T>): Promise<T> {
    const { writerLock, pool } = this.runtime
    return writerLock.runWithoutChangeSignal(() => operation(pool.acquireWriter()))
  }

  /**
   * Admits one caller through the write gate and supplies the lock that a group of admitted callers can share.
   * @param operation - The admitted work, which can acquire the writer through its argument.
   * @returns The value of the operation.
   * @internal
   */
  admitReplicationWrite<T>(
    operation: (lease: <R>(work: (conn: SQLiteConnection) => Promise<R>) => Promise<R>) => Promise<T>,
  ): Promise<T> {
    const { writeGate, writerLock, pool } = this.runtime
    return writeGate.runReplicated(() => operation(work => writerLock.run(() => work(pool.acquireWriter()))))
  }

  /**
   * Returns the registry migration callback that a primary applies when it takes authority.
   * @internal
   */
  get registryMigrations() {
    return this.runtime.replicationEngines.deferred
  }

  /**
   * Returns `true` when the registry that opened this database has row expiry.
   * @internal
   */
  get rowExpiryEnabled(): boolean {
    return this.runtime.rowExpiry
  }

  /** Records the registry's migrations until an attached group can apply them as primary.
   * @param apply - The registry's migration callback.
   * @internal
   */
  deferRegistryMigrations(apply: () => Promise<void>): void {
    this.runtime.replicationEngines.deferred = apply
  }

  /**
   * Returns whether the registry may release this database's connections while keeping its group attached.
   * @internal
   */
  get keepsIdleGroup(): boolean {
    return this.runtime.replicationEngines.pooled
  }

  /**
   * Throws while a replication engine writes to this database, because replacing the file would leave the engine's
   * writer connection on the replaced file.
   *
   * @param operation - The operation that would replace the file, as the error message states it.
   * @throws A `ReplicationError` with `REPLICATION_ACTIVE` while an engine runs.
   * @internal
   */
  assertNoReplicationEngine(operation: string): void {
    this.runtime.replicationEngines.assertNone(operation)
  }
}
