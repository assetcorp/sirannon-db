import type { Database } from '@delali/sirannon-db'
import type { RetentionConfig } from '@mastra/core/storage'
import { LibSQLStore } from '@mastra/libsql'
import { embeddedSqliteClient } from './embedded-client.js'

const STORE_NAME = 'SirannonStore'
const IN_MEMORY_PATH = /^(?:file:)?:memory:/

/**
 * The settings of a {@link SirannonStore}.
 *
 * @public
 */
export interface SirannonStoreConfig {
  /** The identifier of this store, which Mastra reports in its logs and uses to tell stores apart. */
  id: string
  /** The writable Sirannon database, embedded in this process, that keeps every record that Mastra stores. */
  database: Database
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
   * file path, so set it only when two stores open one file through different paths.
   */
  storageIsolationKey?: string
}

const instanceKeys = new WeakMap<Database, string>()
let instanceCount = 0

function isolationKeyOf(database: Database): string {
  if (database.path !== '' && !IN_MEMORY_PATH.test(database.path)) return `sirannon:${database.path}`
  let key = instanceKeys.get(database)
  if (key === undefined) {
    instanceCount += 1
    key = `sirannon:memory:${instanceCount}`
    instanceKeys.set(database, key)
  }
  return key
}

function writableDatabase(database: Database): Database {
  if (database === null || typeof database !== 'object' || typeof database.executeTransaction !== 'function') {
    throw new TypeError('SirannonStore needs a Database that Sirannon opened in this process')
  }
  if (database.readOnly) {
    throw new TypeError(`SirannonStore needs a writable database, and '${database.id}' is open read-only`)
  }
  return database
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
   * @throws A `TypeError` when the database is read-only or is not a database that Sirannon opened in this process.
   */
  constructor(config: SirannonStoreConfig) {
    const database = writableDatabase(config?.database)
    super({
      id: config.id,
      client: embeddedSqliteClient(database),
      disableInit: config.disableInit,
      retention: config.retention,
      maxRetries: config.maxRetries,
      initialBackoffMs: config.initialBackoffMs,
      storageIsolationKey: config.storageIsolationKey ?? isolationKeyOf(database),
    })
    this.name = STORE_NAME
  }
}
