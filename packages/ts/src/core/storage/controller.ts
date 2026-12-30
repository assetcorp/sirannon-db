import type { DatabaseSnapshot, StoredCopySource } from '../backup/database-snapshot.js'
import { type KeptLog, movingKeptLog } from '../backup/kept-log.js'
import type { ConnectionPool } from '../connection-pool.js'
import type { SQLiteDriver, SynchronousLevel } from '../driver/types.js'
import type { WriteAdmission } from '../worker/gate.js'
import type { StorageHost, StorageReader, StoredDatabase } from './engine.js'
import { StorageError } from './errors.js'
import { assertStorableFile, assertWholeFile } from './file-checks.js'
import type { GroupCopy, GroupEntry, GroupRoot, StorageMember, UploadPlan } from './group.js'
import { Listeners } from './listeners.js'
import { LocalPageReaders } from './local-readers.js'
import { resolveStorageOptions } from './options.js'
import { type DatabaseStorageRequest, storedRequestFor } from './request.js'
import { StoredWrites } from './stored-writes.js'
import { switchableDriver } from './switchable-driver.js'
import type { StorageOptions, StorageStatus } from './types.js'

/**
 * Connects one database to the storage engine while the database is in object storage mode, and leaves an ordinary
 * database as it is.
 *
 * @internal
 */
export class DatabaseStorageController implements StoredCopySource {
  /** The driver that opens the connections of the database in either mode. */
  readonly driver: SQLiteDriver
  private current: StoredDatabase | null = null
  private reader: StorageReader | null = null
  private options: StorageOptions | null = null
  private awaited: StorageOptions | null = null
  private planAfterClose: UploadPlan | null = null
  private readonly changes = new Listeners()
  private readonly writes = new Listeners()
  /** The readers that use only the pages on disk. */
  readonly localReaders = new LocalPageReaders()
  private readonly storedWrites = new StoredWrites(() => this.current)
  /** Keeps the frames of the write-ahead log for the backup cycle, and does nothing for an ordinary database. */
  readonly keptLog: KeptLog = movingKeptLog(() => this.current?.keptLog)

  constructor(private readonly request: DatabaseStorageRequest) {
    const { driver } = request
    this.driver =
      driver.createStorageEngine === undefined
        ? driver
        : switchableDriver(driver, path => (path === request.path ? (this.current ?? this.reader) : null))
  }

  /** Whether the database is in object storage mode. */
  get isStored(): boolean {
    return this.current !== null
  }

  /**
   * The storage options of an ordinary database file that moves into the store once its replication group chooses the
   * node that uploads it, or `null` for any other database.
   */
  get awaitedOptions(): StorageOptions | null {
    return this.awaited
  }

  /** Whether the database opens for a replication group, which chooses the node that uploads it. */
  get isReplicated(): boolean {
    return this.request.replicated
  }

  /** Whether an ordinary file of this database moves into the store only through its replication group. */
  get waitsForGroup(): boolean {
    return this.isReplicated && this.current === null
  }

  /** The name of the database in the store, or `null` for a database without the storage option. */
  get storeName(): string | null {
    const options = this.options ?? this.awaited
    return options === null ? null : resolveStorageOptions(this.request.id, options).name
  }

  /** The database as a member of a replication group, or `null` for an ordinary file. */
  get member(): StorageMember | null {
    return this.current?.member ?? null
  }

  /**
   * The upload that the writes on disk need while the database is closed, or `null` when they need none. An open
   * database has a plan while a write waits, and a closed one has the plan that its close leaves.
   */
  get uploadPlan(): UploadPlan | null {
    return this.current === null ? this.planAfterClose : this.current.member.uploadPlan
  }

  /** A number that grows each time that uploaded pages leave the disk. */
  get removals(): number {
    return this.current?.countRemovals() ?? 0
  }

  /**
   * Registers a function that the controller calls when the database moves in or out of the mode, or changes its name.
   * The function returns the call that removes the registration.
   */
  readonly onChange = this.changes.add

  /**
   * Keeps the options of an ordinary database file until its replication group moves the file into the store.
   *
   * @param options - The options, or `null` to leave the database on the local disk alone.
   */
  awaitGroup(options: StorageOptions | null): void {
    if (options !== null) {
      assertStorableFile(this.request)
      resolveStorageOptions(this.request.id, options)
    }
    this.awaited = options
    this.changes.notify()
  }

  /** Returns the checks that every write makes in object storage mode, or `null` for an ordinary database. */
  get admission(): WriteAdmission | null {
    return this.current === null ? null : this.storedWrites
  }

  /**
   * Replaces the files of the database, while each write that waits for the store waits for the uploads of the new files.
   *
   * @param replace - Replaces the files, and starts their uploads again.
   * @returns What `replace` returns.
   */
  whileReplacing<T>(replace: () => Promise<T>): Promise<T> {
    return this.storedWrites.whileReplacing(replace)
  }

  /**
   * Prepares the files of the database before its first connection opens.
   *
   * @param options - The storage options, or `undefined` for an ordinary database.
   * @param refusesWrites - Whether the caller asks for a read-only database, whose files another process can write to.
   * @throws A `StorageError` with `STORAGE_REQUIRED` when the file lacks pages and `options` is `undefined`, and with
   * the code of the failure when the database cannot open in the mode.
   */
  async open(options: StorageOptions | undefined, refusesWrites: boolean): Promise<void> {
    if (options === undefined) return assertWholeFile(this.request)
    assertStorableFile(this.request)
    const { request } = this
    const engine = await request.registry.get()
    if (refusesWrites) {
      this.reader = await engine.openReader(storedRequestFor(request, options))
      return
    }
    if (!request.replicated) {
      if (await engine.isOutOfStore(storedRequestFor(request, options))) return
    } else if (!(await engine.holdsStoredFiles(request.path))) return this.awaitGroup(options)
    await this.install(options)
  }

  /**
   * Sends the requests to the store that a move into the mode needs, while the connections stay open.
   *
   * @param options - The storage options.
   * @param group - The root from which a database of a replication group starts.
   */
  async prepareMove(options: StorageOptions, group?: GroupEntry): Promise<void> {
    assertStorableFile(this.request)
    const engine = await this.request.registry.get()
    await engine.prepareMove(storedRequestFor(this.request, options), group)
  }

  /**
   * Makes every later connection open the database through the storage engine. The caller closes the earlier
   * connections first.
   *
   * @param options - The storage options.
   */
  async install(options: StorageOptions): Promise<void> {
    assertStorableFile(this.request)
    const engine = await this.request.registry.get()
    this.current = await engine.open(storedRequestFor(this.request, options))
    this.options = options
    this.awaited = null
    this.changes.notify()
  }

  /**
   * Closes the files of a database in object storage mode, and opens the ones in their place under the current key. The
   * caller closes every connection first.
   */
  async reopenFiles(): Promise<void> {
    const { current, options } = this
    if (current === null || options === null) return
    await current.close()
    await this.install(options)
  }

  /**
   * Opens a copy of a replica's database from a root of the primary.
   *
   * @param root - The root.
   * @returns The copy, whose install puts the database in object storage mode.
   */
  async openCopy(root: GroupRoot): Promise<GroupCopy> {
    const options = this.options ?? this.awaited
    if (options === null) throw this.ordinaryError()
    const engine = await this.request.registry.get()
    const copy = await engine.openRootCopy(storedRequestFor(this.request, options), root)
    return {
      databaseBytes: copy.databaseBytes,
      open: () => copy.open(),
      install: () => this.replaceFiles(options, () => copy.install()),
      discard: () => copy.discard(),
    }
  }

  /**
   * Puts an ordinary database file in the place of a stored database. The caller closes every connection first.
   *
   * @param sourcePath - The path of the ordinary file.
   */
  async replaceFile(sourcePath: string): Promise<void> {
    const { options } = this
    const stored = this.requireStored()
    if (options !== null) await this.replaceFiles(options, () => stored.replaceFile(sourcePath))
  }

  /**
   * Returns whether a failure comes from a page that the store holds only in a newer state of the database.
   *
   * @param error - The failure.
   */
  async isSupersededAt(error: unknown): Promise<boolean> {
    if (!(error instanceof StorageError) || error.code !== 'STORAGE_UNAVAILABLE') return false
    return this.current?.isSuperseded().catch(() => false) ?? false
  }

  /**
   * Closes the files after an open fails. The close deletes the files of a replica when the store holds a page of them
   * only in a newer state of the database, so that the replica can join its group from the store.
   *
   * @param error - The failure of the open.
   * @returns Whether the replica can open again without files.
   */
  async closeAfter(error: unknown): Promise<boolean> {
    const startsOver = this.request.replicated && (await this.isSupersededAt(error))
    if (startsOver) this.current?.discardOnClose()
    return this.close().then(
      () => startsOver,
      () => false,
    )
  }

  private async replaceFiles(options: StorageOptions, replace: () => Promise<void>): Promise<void> {
    try {
      await replace()
    } catch (err) {
      const engine = await this.request.registry.get()
      if (await engine.holdsStoredFiles(this.request.path)) await this.install(options)
      throw err
    }
    await this.install(options)
  }

  /**
   * Turns the files into one ordinary SQLite file, so that every later connection opens it without the storage engine.
   * The caller closes the earlier connections first.
   *
   * @throws The failure of the conversion, after which the database is in the mode as before.
   */
  async restoreFile(): Promise<void> {
    const options = this.options
    try {
      await this.requireStored().restoreFile()
    } catch (err) {
      if (options !== null) await this.install(options)
      throw err
    }
    this.current = null
    this.options = null
    this.changes.notify()
  }

  /**
   * Returns the level at which the writer commits, because the local disk has to hold every confirmed write durably
   * until the store holds it.
   *
   * @param configured - The level that the caller configures.
   * @returns `'full'` or `'extra'` in object storage mode, and `configured` otherwise.
   */
  synchronous(configured: SynchronousLevel): SynchronousLevel {
    return this.current === null || configured === 'extra' ? configured : 'full'
  }

  /**
   * Starts the uploads of the open database.
   *
   * @param host - The open database.
   */
  attach(host: StorageHost): void {
    this.localReaders.start()
    this.current?.attach(host)
  }

  /** Tells the uploads that a hold of the writer ends. */
  readonly noteHoldEnded = this.writes.notify

  /**
   * Registers a function that the database calls after each hold of the writer. The function returns the call that
   * removes the registration.
   */
  readonly onWrite = this.writes.add

  /**
   * Returns the readers that use only the pages on disk, and opens them for the first read that needs them.
   *
   * @param open - Opens the readers.
   * @returns The readers, or `null` for an ordinary database, whose every page is on disk, and for a database whose
   * uploads end.
   */
  localPageReaders(open: () => Promise<ConnectionPool>): Promise<ConnectionPool> | null {
    return this.current === null && !this.reader?.isStored ? null : this.localReaders.get(open)
  }

  /**
   * Removes the pages that the store holds from disk.
   *
   * @returns The number of bytes that the removal frees.
   */
  clearCache(): Promise<number> {
    return (this.reader ?? this.requireStored()).clearCache()
  }

  /** Returns how much of the database is in the store and on disk, or `null` for an ordinary database. */
  status(): StorageStatus | null {
    return (this.current ?? this.reader)?.status() ?? null
  }

  /**
   * Uploads every committed write, and opens the state that the store holds for a backup.
   *
   * @returns The whole database at the commit of that upload, which the caller releases.
   */
  openSnapshot(): Promise<DatabaseSnapshot> {
    return this.requireStored().openSnapshot()
  }

  /**
   * Returns the database in the storage engine.
   *
   * @returns The stored database.
   * @throws A `StorageError` with `STORAGE_UNSUPPORTED` for an ordinary database.
   */
  requireStored(): StoredDatabase {
    if (this.current !== null) return this.current
    throw this.ordinaryError()
  }

  private ordinaryError(): StorageError {
    const { id } = this.request
    return this.awaited === null
      ? new StorageError(
          `Database '${id}' is on the local disk alone, because it opens without the storage option`,
          'STORAGE_UNSUPPORTED',
        )
      : new StorageError(
          `Database '${id}' waits for its replication group before it moves into the object store`,
          'STORAGE_UNAVAILABLE',
        )
  }

  /**
   * Changes the limits and the schedule of a database in object storage mode.
   *
   * @param options - The options, with the same store and the same name.
   */
  change(options: StorageOptions): void {
    this.requireStored().change(options)
    this.options = options
  }

  /**
   * Ends the uploads before the connections of the database close.
   *
   * @param skipsLastUpload - Whether to leave out the last upload that the options ask for.
   */
  async finish(skipsLastUpload = false): Promise<void> {
    await this.localReaders.end()
    await this.current?.finish(skipsLastUpload)
  }

  /** Releases the files after the last connection closes. */
  async close(): Promise<void> {
    const { current, reader, request } = this
    try {
      await reader?.close()
      this.planAfterClose = (await current?.close()) ?? null
    } finally {
      this.current = null
      this.reader = null
      if (request.ownsRegistry) await request.registry.close()
    }
  }
}
