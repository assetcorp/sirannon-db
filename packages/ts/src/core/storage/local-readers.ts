import { ConnectionPool } from '../connection-pool.js'
import type { SQLiteDriver } from '../driver/types.js'
import type { DatabaseFileConnections } from '../file-connections.js'

const READ_DRAIN_TIMEOUT_MS = 30_000

/**
 * The settings with which {@link openLocalPageReaders} opens its readers.
 *
 * @internal
 */
export interface LocalReaderSettings {
  driver: SQLiteDriver
  path: string
  fileConnections: DatabaseFileConnections
  readPoolSize?: number
  connectionIdleTimeout?: number
}

/**
 * Opens readers of a stored database that use only the pages on disk. A read that needs an absent page fails with
 * `STORAGE_PAGE_ABSENT`.
 *
 * @param settings - The driver, the path, and the limits of the pool.
 * @returns The readers.
 * @internal
 */
export function openLocalPageReaders(settings: LocalReaderSettings): Promise<ConnectionPool> {
  const { driver, path, fileConnections, readPoolSize, connectionIdleTimeout } = settings
  return ConnectionPool.create({
    driver: {
      ...driver,
      open: (_path, options) => fileConnections.open({ ...options, localPagesOnly: true }),
    },
    path,
    readOnly: true,
    readPoolSize,
    connectionIdleTimeout,
  })
}

/**
 * Holds the readers of one stored database that use only the pages on disk, from the first read that needs them.
 *
 * @internal
 */
export class LocalPageReaders {
  private readers: Promise<ConnectionPool> | null = null
  private ended = false

  /** Allows readers again after {@link LocalPageReaders.end}. */
  start(): void {
    this.ended = false
  }

  /**
   * Returns the open readers, and opens them for the first read.
   *
   * @param open - Opens the readers.
   * @returns The readers, or `null` once the uploads of the database end.
   */
  get(open: () => Promise<ConnectionPool>): Promise<ConnectionPool> | null {
    if (this.ended) return null
    if (this.readers === null) {
      const opening = open()
      this.readers = opening
      opening.catch(() => {
        if (this.readers === opening) this.readers = null
      })
    }
    return this.readers
  }

  /**
   * Starts to close the readers, each once its read ends. The call returns before that, and
   * {@link DatabaseFileConnections.closeForReplacement} waits for the connections.
   */
  readonly release = async (): Promise<void> => {
    const { readers } = this
    this.readers = null
    readers
      ?.then(pool => pool.closeReaders(READ_DRAIN_TIMEOUT_MS, 'storage move').finally(() => pool.close()))
      .catch(() => undefined)
  }

  /** Closes the readers, after which {@link LocalPageReaders.get} opens none. */
  async end(): Promise<void> {
    const { readers } = this
    this.readers = null
    this.ended = true
    await readers?.then(pool => pool.close()).catch(() => undefined)
  }
}
