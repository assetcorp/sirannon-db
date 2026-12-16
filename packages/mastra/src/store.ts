import type { Database } from '@delali/sirannon-db'
import type { RetentionConfig } from '@mastra/core/storage'
import { LibSQLStore } from '@mastra/libsql'
import { embeddedSqliteClient } from './embedded-client.js'

const STORE_NAME = 'SirannonStore'
const IN_MEMORY_PATH = ':memory:'
const URI_PREFIX = 'file:'
const REMOTE_DATABASE_METHODS = ['query', 'execute', 'transaction', 'batch'] as const

function decoded(text: string): string {
  try {
    return decodeURIComponent(text)
  } catch {
    return text
  }
}

function isInMemoryPath(path: string): boolean {
  if (path === '' || path === IN_MEMORY_PATH) return true
  if (!path.startsWith(URI_PREFIX)) return false
  const [uri = ''] = path.slice(URI_PREFIX.length).split('#', 1)
  const queryStart = uri.indexOf('?')
  const location = queryStart === -1 ? uri : uri.slice(0, queryStart)
  if (decoded(location) === IN_MEMORY_PATH) return true
  if (queryStart === -1) return false
  return uri
    .slice(queryStart + 1)
    .split('&')
    .some(pair => {
      const equals = pair.indexOf('=')
      return equals !== -1 && decoded(pair.slice(0, equals)) === 'mode' && decoded(pair.slice(equals + 1)) === 'memory'
    })
}

/**
 * The settings of a {@link SirannonStore}.
 *
 * @public
 */
export interface SirannonStoreConfig {
  /** The identifier of this store, which Mastra reports in its logs and uses to tell stores apart. */
  id: string
  /**
   * The writable Sirannon database, embedded in this process, that keeps every record that Mastra stores. The store
   * refuses a `RemoteDatabase` from the Sirannon client.
   */
  database: Database
  /**
   * When true, the store creates no tables on first use, so you have to call `init()` yourself before Mastra reads
   * or writes, for example from a deployment script.
   */
  disableInit?: boolean
  /** The age after which `prune()` deletes the rows of each table, per storage domain. Rows are kept by default. */
  retention?: RetentionConfig
  /**
   * The most tries that the store makes at one write, counting the first, when SQLite keeps reporting that the
   * database is busy or locked. The default of 5 therefore allows up to four retries, and the value has to be a
   * whole number of at least 1.
   */
  maxRetries?: number
  /** The wait before the first retry, in milliseconds, which doubles with each retry. Defaults to 100. */
  initialBackoffMs?: number
  /**
   * The key that tells Mastra which database this store's Knowledge tables are in. It defaults to the database's
   * file path, so set it only when two stores open one file through different paths.
   */
  storageIsolationKey?: string
}

function isRemoteDatabase(value: object): boolean {
  const candidate = value as Record<string, unknown>
  return (
    typeof candidate.id === 'string' &&
    REMOTE_DATABASE_METHODS.every(method => typeof candidate[method] === 'function') &&
    typeof candidate.executeTransaction !== 'function'
  )
}

function writableDatabase(database: Database): Database {
  if (database !== null && typeof database === 'object' && isRemoteDatabase(database)) {
    throw new TypeError(
      'SirannonStore supports only a Database that Sirannon opened in this process, and this value is a RemoteDatabase from the Sirannon client; open the database with sirannon.open() in the process that runs Mastra',
    )
  }
  if (database === null || typeof database !== 'object' || typeof database.executeTransaction !== 'function') {
    throw new TypeError('SirannonStore needs a Database that Sirannon opened in this process')
  }
  if (database.readOnly) {
    throw new TypeError(`SirannonStore needs a writable database, and '${database.id}' is open read-only`)
  }
  if (isInMemoryPath(database.path)) {
    throw new TypeError(`SirannonStore needs a database file, and '${database.id}' is an in-memory database`)
  }
  return database
}

function writeAttempts(maxRetries: number | undefined): number | undefined {
  if (maxRetries === undefined) return undefined
  if (typeof maxRetries !== 'number' || !Number.isSafeInteger(maxRetries) || maxRetries < 1) {
    throw new RangeError(
      `SirannonStore needs maxRetries to be a whole number of at least 1, because it counts every try of a write including the first, and it is ${String(maxRetries)}`,
    )
  }
  return maxRetries
}

/**
 * A Mastra storage adapter that keeps every record Mastra stores in a Sirannon database embedded in this process.
 *
 * It covers every storage domain that Mastra defines, including threads, messages, resources, workflow snapshots,
 * scores, traces, and the editor's agents and prompt blocks, and it creates their tables on first use. Pass it to
 * `new Mastra({ storage })` or to `new Memory({ storage })`. The database has to be writable, and the store leaves
 * it open when it closes, because the Sirannon registry that opened it owns it.
 *
 * @public
 */
export class SirannonStore extends LibSQLStore {
  /**
   * Returns a store that keeps Mastra's records in `config.database`.
   *
   * @param config - The store identifier, the database, and the optional storage settings.
   * @throws A `TypeError` when the database is read-only, is in memory, is a `RemoteDatabase` from the Sirannon client,
   * or is not a database that Sirannon opened in this process, and a `RangeError` when `maxRetries` is not a whole
   * number of at least 1.
   */
  constructor(config: SirannonStoreConfig) {
    const database = writableDatabase(config?.database)
    const maxRetries = writeAttempts(config.maxRetries)
    super({
      id: config.id,
      client: embeddedSqliteClient(database),
      disableInit: config.disableInit,
      retention: config.retention,
      maxRetries,
      initialBackoffMs: config.initialBackoffMs,
      storageIsolationKey: config.storageIsolationKey ?? `sirannon:${database.path}`,
    })
    this.name = STORE_NAME
  }
}
