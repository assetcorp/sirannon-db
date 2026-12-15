import type { Database } from '@delali/sirannon-db'
import type { RemoteDatabase } from '@delali/sirannon-db/client'
import type { RetentionConfig } from '@mastra/core/storage'
import { LibSQLStore, type SqliteClient } from '@mastra/libsql'
import { embeddedSqliteClient } from './embedded-client.js'
import { remoteSqliteClient } from './remote-client.js'

const STORE_NAME = 'SirannonStore'
const IN_MEMORY_PATH = ':memory:'
const URI_PREFIX = 'file:'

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

const REMOTE_DATABASE_METHODS = ['query', 'execute', 'transaction', 'batch'] as const

/**
 * The settings of a {@link SirannonStore}.
 *
 * @public
 */
export interface SirannonStoreConfig {
  /** The identifier of this store, which Mastra reports in its logs and uses to tell stores apart. */
  id: string
  /**
   * The Sirannon database that keeps every record that Mastra stores: a writable `Database` embedded in this process,
   * or the client's handle to a database on a Sirannon server, which has to accept SQL and has to use the WebSocket
   * transport.
   */
  database: Database | RemoteDatabase
  /**
   * When true, the store creates no tables on first use, so you have to call `init()` yourself before Mastra reads
   * or writes, for example from a deployment script.
   */
  disableInit?: boolean
  /** The age after which `prune()` deletes the rows of each table, per storage domain. Rows are kept by default. */
  retention?: RetentionConfig
  /** How many times the store retries a write that fails because the database is busy. Defaults to 5. */
  maxRetries?: number
  /** The wait before the first retry, in milliseconds, which doubles with each retry. Defaults to 100. */
  initialBackoffMs?: number
  /**
   * The key that tells Mastra which database this store's Knowledge tables are in. It defaults to the database's
   * file path, or to the database identifier on a server, so set it when two stores reach one database through
   * different paths, or when two servers hold databases with the same identifier.
   */
  storageIsolationKey?: string
}

interface StoreClient {
  readonly client: SqliteClient
  readonly isolationKey: string
}

function isEmbedded(database: Database | RemoteDatabase): database is Database {
  return typeof (database as Partial<Database>).executeTransaction === 'function'
}

function isRemote(database: Database | RemoteDatabase): database is RemoteDatabase {
  return (
    typeof database.id === 'string' &&
    REMOTE_DATABASE_METHODS.every(method => typeof (database as Partial<RemoteDatabase>)[method] === 'function')
  )
}

function embeddedClient(database: Database): StoreClient {
  if (database.readOnly) {
    throw new TypeError(`SirannonStore needs a writable database, and '${database.id}' is open read-only`)
  }
  if (isInMemoryPath(database.path)) {
    throw new TypeError(`SirannonStore needs a database file, and '${database.id}' is an in-memory database`)
  }
  return { client: embeddedSqliteClient(database), isolationKey: `sirannon:${database.path}` }
}

function storeClient(database: Database | RemoteDatabase): StoreClient {
  if (database === null || typeof database !== 'object') {
    throw new TypeError('SirannonStore needs a Sirannon Database or a RemoteDatabase from the Sirannon client')
  }
  if (isEmbedded(database)) return embeddedClient(database)
  if (isRemote(database)) {
    return { client: remoteSqliteClient(database), isolationKey: `sirannon:remote:${database.id}` }
  }
  throw new TypeError('SirannonStore needs a Sirannon Database or a RemoteDatabase from the Sirannon client')
}

/**
 * A Mastra storage adapter that keeps every record Mastra stores in a Sirannon database, embedded in this process or
 * on a Sirannon server.
 *
 * It covers every storage domain that Mastra defines, including threads, messages, resources, workflow snapshots,
 * scores, traces, and the editor's agents and prompt blocks, and it creates their tables on first use. Pass it to
 * `new Mastra({ storage })` or to `new Memory({ storage })`. The store leaves the database open when it closes,
 * because the Sirannon registry or client that opened it owns it.
 *
 * @public
 */
export class SirannonStore extends LibSQLStore {
  /**
   * Returns a store that keeps Mastra's records in `config.database`.
   *
   * @param config - The store identifier, the database, and the optional storage settings.
   * @throws A `TypeError` when an embedded database is read-only or in memory, or when the value is neither a
   * Sirannon `Database` nor a `RemoteDatabase`.
   */
  constructor(config: SirannonStoreConfig) {
    const { client, isolationKey } = storeClient(config?.database)
    super({
      id: config.id,
      client,
      disableInit: config.disableInit,
      retention: config.retention,
      maxRetries: config.maxRetries,
      initialBackoffMs: config.initialBackoffMs,
      storageIsolationKey: config.storageIsolationKey ?? isolationKey,
    })
    this.name = STORE_NAME
  }
}
