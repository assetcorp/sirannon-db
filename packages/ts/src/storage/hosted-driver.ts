import { type ErrorTranslation, mapConnectionErrors } from '../core/driver/error-mapping.js'
import type { OpenOptions, SQLiteConnection, SQLiteDriver, SynchronousLevel } from '../core/driver/types.js'
import { SirannonError } from '../core/errors.js'
import { StorageError } from '../core/storage/errors.js'
import type { WorkerHostOptions } from '../core/worker/host.js'
import { watchNodeWriteAheadLog } from '../drivers/node-file-watch.js'
import { describeFailure } from './failure-log.js'
import { PAGE_ABSENT_CODE, STORE_UNAVAILABLE_CODE, STORED_PAGE_CORRUPT_CODE } from './native-pages.js'
import { RoamingReader } from './roaming-reader.js'
import type { StorageThread, ThreadSet } from './worker-threads.js'

type WriterHostStart = NonNullable<SQLiteDriver['startWriterHost']>
type KeySource = () => Promise<Uint8Array>

/**
 * What the hosted driver needs from the database whose connections it opens.
 *
 * @internal
 */
export interface HostedDatabase {
  base: SQLiteDriver
  startHost: WriterHostStart
  path: string
  readers: ThreadSet
  writers: ThreadSet
  encryptionKey: KeySource | undefined
  /** Whether a writer uses the journal mode in its options. A writer uses the write-ahead log by default. */
  keepsJournalMode?: boolean
  /** Returns the last failure of a fetch, or `null` when the last fetch succeeds. */
  lastFailure: () => unknown
  /** The files that another process can replace, or `undefined` when this process writes to them. */
  replaceable?: ReplaceableFiles
}

/**
 * The files of a database that another process writes to and can replace.
 *
 * @internal
 */
export interface ReplaceableFiles {
  /**
   * Opens a connection to the newest files.
   *
   * @param connect - Opens the connection.
   * @returns What `connect` returns.
   */
  open<T>(connect: () => Promise<T>): Promise<T>
  /**
   * Returns whether a failure comes from a replacement of the files.
   *
   * @param error - The failure.
   */
  isReplaced(error: unknown): boolean
}

function storageFailures({ path, lastFailure, replaceable }: HostedDatabase): ErrorTranslation {
  return failure => {
    if (failure instanceof SirannonError || typeof failure !== 'object' || failure === null) return null
    const { code } = failure as { code?: unknown }
    if (replaceable?.isReplaced(failure)) {
      return new StorageError(
        `Another process replaces the files at ${path} during the read, so send the read again`,
        'STORAGE_UNAVAILABLE',
        failure,
      )
    }
    if (code === PAGE_ABSENT_CODE) {
      return new StorageError(
        'The disk of this node lacks a page that the query needs, and the query reads only the pages on disk',
        'STORAGE_PAGE_ABSENT',
        failure,
      )
    }
    const reason = lastFailure()
    const detail = reason === null ? '' : `: ${describeFailure(reason).message}`
    const cause = (reason as { cause?: unknown } | null)?.cause ?? reason ?? failure
    if (code === STORE_UNAVAILABLE_CODE) {
      return new StorageError(
        `Sirannon cannot fetch a page of ${path} that the statement needs${detail}`,
        'STORAGE_UNAVAILABLE',
        cause,
      )
    }
    if (code === STORED_PAGE_CORRUPT_CODE) {
      return new StorageError(`A stored page of ${path} fails its check${detail}`, 'STORAGE_CORRUPT', cause)
    }
    return null
  }
}

function keysFrom(first: Uint8Array | undefined, later: KeySource | undefined): KeySource | undefined {
  if (first === undefined) return later
  let held: Uint8Array | null = Uint8Array.from(first)
  return async () => {
    if (held !== null) {
      const key = held
      held = null
      return key
    }
    if (later === undefined) throw new SirannonError('The database has no key function', 'INVALID_ENCRYPTION_KEY')
    return later()
  }
}

function durableLevel(level: SynchronousLevel | undefined): SynchronousLevel {
  return level === 'extra' ? 'extra' : 'full'
}

/**
 * Returns a driver whose connections to one database execute on worker threads and fetch absent pages from the store. A
 * statement that waits for a page blocks its thread, and the thread that serves the application stays free. The driver
 * opens every other path as the base driver does.
 *
 * @param database - The base driver, the threads, and the path.
 * @returns The driver.
 * @internal
 */
export function hostedDriver(database: HostedDatabase): SQLiteDriver {
  const { base, startHost, path, readers, writers, replaceable } = database
  const translate = storageFailures(database)
  const features = {
    limitsTime: base.capabilities.executionTimeouts === true,
    countsRows: base.capabilities.rowCounts,
  }

  async function openWriter(options: OpenOptions, hostOptions: WorkerHostOptions): Promise<SQLiteConnection> {
    const thread = writers.pick()
    thread.connections++
    thread.pending++
    const release = () => {
      thread.connections--
      thread.pending--
    }
    let connection: SQLiteConnection
    try {
      connection = await startHost(
        path,
        {
          ...options,
          ...(database.keepsJournalMode ? {} : { walMode: true }),
          synchronous: durableLevel(options.synchronous),
        },
        { ...hostOptions, pool: thread.pool },
      )
    } catch (err) {
      release()
      throw translate(err) ?? err
    }
    const close = connection.close
    let released = false
    connection.close = async () => {
      try {
        await close.call(connection)
      } finally {
        if (!released) release()
        released = true
      }
    }
    return mapConnectionErrors(connection, translate)
  }

  async function openReader(options: OpenOptions, hostOptions: WorkerHostOptions): Promise<SQLiteConnection> {
    const openOn = (thread: StorageThread) =>
      startHost(path, options, { ...hostOptions, pool: thread.pool, writeTimeoutMs: 0, maxRestarts: 0 })
    try {
      const reader = await RoamingReader.open(
        readers,
        replaceable === undefined ? openOn : thread => replaceable.open(() => openOn(thread)),
        features,
        replaceable?.isReplaced,
      )
      return mapConnectionErrors(reader, translate)
    } catch (err) {
      throw translate(err) ?? err
    }
  }

  const driver: SQLiteDriver = {
    ...base,
    open(openedPath, options = {}) {
      if (openedPath !== path) return base.open(openedPath, options)
      const { encryption, ...settings } = options
      const encryptionKey = keysFrom(encryption?.key, database.encryptionKey)
      if (settings.readonly) return openReader(settings, { encryptionKey })
      return openWriter(settings, { writeTimeoutMs: 0, encryptionKey })
    },
    startWriterHost(openedPath, options, hostOptions = {}) {
      if (openedPath !== path) return startHost(openedPath, options, hostOptions)
      const keyed = { encryptionKey: database.encryptionKey, ...hostOptions }
      return options.readonly ? openReader(options, keyed) : openWriter(options, keyed)
    },
    watchDatabaseFile: (openedPath, onChange, onLost) =>
      openedPath === path
        ? watchNodeWriteAheadLog(openedPath, onChange, onLost)
        : (base.watchDatabaseFile?.(openedPath, onChange, onLost) ?? null),
  }
  return driver
}
