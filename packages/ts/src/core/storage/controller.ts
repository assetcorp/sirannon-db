import type { DatabaseSnapshot, StoredCopySource } from '../backup/database-snapshot.js'
import type { KeptLog } from '../backup/kept-log.js'
import type { ConnectionPool } from '../connection-pool.js'
import { isPlainFilePath } from '../database-path.js'
import type { SQLiteDriver, SynchronousLevel } from '../driver/types.js'
import { moveLocalStoreCopy } from '../encryption/key-change-store.js'
import type { EncryptionKeyring } from '../encryption/keyring.js'
import type { WriteAdmission } from '../worker/gate.js'
import type { StorageHost, StoredDatabase, StoredDatabaseRequest } from './engine.js'
import { StorageError } from './errors.js'
import type { StorageRegistry } from './registry.js'
import type { StorageOptions, StorageStatus } from './types.js'

const PAGE_MAP_SUFFIX = '-pages'
const READ_DRAIN_TIMEOUT_MS = 30_000

/**
 * What {@link DatabaseStorageController} needs to open one database.
 *
 * @internal
 */
export interface DatabaseStorageRequest {
  id: string
  path: string
  /** The driver of the registry. */
  driver: SQLiteDriver
  registry: StorageRegistry
  keyring: EncryptionKeyring
  /** Whether the controller closes the registry with the database. */
  ownsRegistry: boolean
  /** Whether the database uses the write-ahead log. */
  walMode: boolean
}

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
  private options: StorageOptions | null = null
  private readonly writeListeners = new Set<() => void>()
  private localReaders: Promise<ConnectionPool> | null = null
  private finishing = false
  private replacing: Promise<void> | null = null
  private readonly writeAdmission: WriteAdmission = {
    admitWrite: () => this.current?.admitWrite(),
    confirmWrite: () => this.confirmWrite(),
  }
  /** Keeps the frames of the write-ahead log for the backup cycle, and does nothing for an ordinary database. */
  readonly keptLog: KeptLog

  private delegatedLog(): KeptLog {
    const kept = () => this.current?.keptLog
    return {
      get isFree() {
        return kept()?.isFree ?? true
      },
      untilFree: async () => kept()?.untilFree(),
      confirm: async () => kept()?.confirm(),
      release: async () => kept()?.release(),
    }
  }

  constructor(private readonly request: DatabaseStorageRequest) {
    const { driver } = request
    this.keptLog = this.delegatedLog()
    this.driver = driver.createStorageEngine === undefined ? driver : this.switchable(driver)
  }

  private storedAt(path: string): StoredDatabase | null {
    return path === this.request.path ? this.current : null
  }

  private switchable(base: SQLiteDriver): SQLiteDriver {
    const { startWriterHost, watchDatabaseFile } = base
    return {
      ...base,
      open: (path, options) => {
        const stored = this.storedAt(path)
        return stored === null ? base.open(path, options) : stored.driver.open(stored.path, options)
      },
      ...(startWriterHost && {
        startWriterHost: (path, options, hostOptions) => {
          const stored = this.storedAt(path)
          return stored?.driver.startWriterHost
            ? stored.driver.startWriterHost(stored.path, options, hostOptions)
            : startWriterHost.call(base, path, options, hostOptions)
        },
      }),
      ...(watchDatabaseFile && {
        watchDatabaseFile: (path, onChange, onLost) => {
          const stored = this.storedAt(path)
          return stored?.driver.watchDatabaseFile
            ? stored.driver.watchDatabaseFile(stored.path, onChange, onLost)
            : watchDatabaseFile.call(base, path, onChange, onLost)
        },
      }),
    }
  }

  /** Whether the database is in object storage mode. */
  get isStored(): boolean {
    return this.current !== null
  }

  /** Returns the checks that every write makes in object storage mode, or `null` for an ordinary database. */
  get admission(): WriteAdmission | null {
    return this.current === null ? null : this.writeAdmission
  }

  private async confirmWrite(): Promise<void> {
    for (;;) {
      while (this.replacing !== null) await this.replacing
      const { current } = this
      try {
        await current?.confirmWrite()
        return
      } catch (err) {
        if (this.current === current && this.replacing === null) throw err
      }
    }
  }

  /**
   * Replaces the files of the database. A write that waits for the store waits until the replacement ends, and then for
   * the uploads of the new files.
   *
   * @param replace - Replaces the files, and starts their uploads again.
   * @returns What `replace` returns.
   */
  async whileReplacing<T>(replace: () => Promise<T>): Promise<T> {
    const running = Promise.resolve().then(replace)
    this.replacing = running.then(
      () => undefined,
      () => undefined,
    )
    try {
      return await running
    } finally {
      this.replacing = null
    }
  }

  /**
   * Prepares the files of the database before its first connection opens.
   *
   * @param options - The storage options, or `undefined` for an ordinary database.
   * @param refusesWrites - Whether the caller asks for a read-only database.
   * @throws A `StorageError` with `STORAGE_REQUIRED` when the file lacks pages and `options` is `undefined`, and with
   * the code of the failure when the database cannot open in the mode.
   */
  async open(options: StorageOptions | undefined, refusesWrites: boolean): Promise<void> {
    if (options === undefined) return this.assertWholeFile()
    if (refusesWrites) {
      throw new StorageError(
        `Database '${this.request.id}' is read-only, and object storage mode opens a database for writes`,
        'STORAGE_UNSUPPORTED',
      )
    }
    await this.install(options)
  }

  private assertCanStore(): void {
    const { id, path, walMode } = this.request
    if (!isPlainFilePath(path)) {
      throw new StorageError(
        `Database '${id}' needs an ordinary file path for object storage mode`,
        'STORAGE_UNSUPPORTED',
      )
    }
    if (!walMode) {
      throw new StorageError(
        `Database '${id}' has walMode set to false, and object storage mode needs the write-ahead log`,
        'INVALID_STORAGE',
      )
    }
  }

  private storedRequest(options: StorageOptions): StoredDatabaseRequest {
    const { id, path, driver, keyring } = this.request
    return {
      id,
      path,
      options,
      driver,
      ...(keyring.encrypted ? { encryptionKey: () => keyring.freshKeyBytes() } : {}),
      moveStoreCopy: async () => {
        if (driver.files !== undefined) await moveLocalStoreCopy(driver.files, path)
      },
    }
  }

  /**
   * Sends the requests to the store that a move into the mode needs, while the connections stay open.
   *
   * @param options - The storage options.
   */
  async prepareMove(options: StorageOptions): Promise<void> {
    this.assertCanStore()
    const engine = await this.request.registry.get()
    await engine.prepareMove(this.storedRequest(options))
  }

  /**
   * Makes every later connection open the database through the storage engine. The caller closes the earlier
   * connections first.
   *
   * @param options - The storage options.
   */
  async install(options: StorageOptions): Promise<void> {
    this.assertCanStore()
    const engine = await this.request.registry.get()
    this.current = await engine.open(this.storedRequest(options))
    this.options = options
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
  }

  private async assertWholeFile(): Promise<void> {
    const { id, path, driver } = this.request
    if (driver.files === undefined || !isPlainFilePath(path)) return
    if (!(await driver.files.exists(`${path}${PAGE_MAP_SUFFIX}`))) return
    throw new StorageError(
      `The file of database '${id}' lacks pages that the object store holds, so open it with the storage option`,
      'STORAGE_REQUIRED',
    )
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
    this.finishing = false
    this.current?.attach(host)
  }

  /** Tells the uploads that a hold of the writer ends. */
  readonly noteHoldEnded = (): void => {
    for (const listener of this.writeListeners) listener()
  }

  /**
   * Registers a function that the database calls after each hold of the writer.
   *
   * @param listener - The function to call.
   * @returns A function that removes the registration.
   */
  readonly onWrite = (listener: () => void): (() => void) => {
    this.writeListeners.add(listener)
    return () => {
      this.writeListeners.delete(listener)
    }
  }

  /**
   * Returns the readers that use only the pages on disk, and opens them for the first read that needs them.
   *
   * @param open - Opens the readers.
   * @returns The readers, or `null` for an ordinary database, whose every page is on disk, and for a database whose
   * uploads end.
   */
  localPageReaders(open: () => Promise<ConnectionPool>): Promise<ConnectionPool> | null {
    if (this.current === null || this.finishing) return null
    if (this.localReaders === null) {
      const opening = open()
      this.localReaders = opening
      opening.catch(() => {
        if (this.localReaders === opening) this.localReaders = null
      })
    }
    return this.localReaders
  }

  /**
   * Starts to close the readers that use only the pages on disk, each once its read ends. The call returns before that,
   * and {@link DatabaseFileConnections.closeForReplacement} waits for the connections.
   */
  readonly releaseLocalReaders = async (): Promise<void> => {
    const { localReaders } = this
    this.localReaders = null
    localReaders
      ?.then(readers => readers.closeReaders(READ_DRAIN_TIMEOUT_MS, 'storage move').finally(() => readers.close()))
      .catch(() => undefined)
  }

  /** Returns how much of the database is in the store and on disk, or `null` for an ordinary database. */
  status(): StorageStatus | null {
    return this.current?.status() ?? null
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
    if (this.current === null) {
      throw new StorageError(
        `Database '${this.request.id}' is on the local disk alone, because it opens without the storage option`,
        'STORAGE_UNSUPPORTED',
      )
    }
    return this.current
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
    const { localReaders } = this
    this.localReaders = null
    this.finishing = true
    await localReaders?.then(readers => readers.close()).catch(() => undefined)
    await this.current?.finish(skipsLastUpload)
  }

  /** Releases the files after the last connection closes. */
  async close(): Promise<void> {
    const { current, request } = this
    try {
      await current?.close()
    } finally {
      this.current = null
      if (request.ownsRegistry) await request.registry.close()
    }
  }
}
