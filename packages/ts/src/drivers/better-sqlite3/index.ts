import { defineDriver } from '../../core/driver/define.js'
import { loadThroughRuntime } from '../../core/driver/extension.js'
import { createStatementCache } from '../../core/driver/statement-cache.js'
import { synchronousPragmaValue } from '../../core/driver/synchronous.js'
import type { OpenOptions, SQLiteConnection, SQLiteDriver, SQLiteStatement } from '../../core/driver/types.js'
import { bindableParams, narrowRowIntegers, narrowRowsIntegers, narrowSafeBigInt } from '../../core/driver/values.js'
import { EncryptionError } from '../../core/encryption/errors.js'
import { reportEncryptedPageFailures } from '../../core/encryption/page-errors.js'
import { WriterWorker } from '../../core/worker/host.js'
import { rollbackAfterError } from '../../core/writer-transaction.js'
import { asyncLocalWriterContext } from '../async-local-writer-context.js'
import { watchNodeDatabaseFile } from '../node-file-watch.js'
import { nodeDatabaseFiles } from '../node-files.js'
import { nodeBackupEngine, nodeResolveExtensionPath, nodeStreamingSupport } from '../node-runtime.js'
import { readWithColumns } from './column-reads.js'
import { copyDatabaseWithBetterSqlite3 } from './copy.js'
import {
  assertKeyFitsFile,
  classifyDatabasePath,
  classifyOpenDatabase,
  ENCRYPTION_FEATURE,
  type EncryptingDatabase,
  keyConnection,
  probeDatabaseFile,
} from './encryption.js'
import {
  bindStoredPages,
  OBJECT_STORAGE_FEATURE,
  type StoredPagesDatabase,
  storageEngineFactory,
} from './object-storage.js'
import { bindDatabasePages } from './pages.js'
import {
  countingStatement,
  ROW_COUNTS_FEATURE,
  RowCountTaker,
  runCountedBatch,
  runCountedBatchSummary,
} from './row-counting.js'
import { loadSirannonSqlite, type SirannonSqliteFeature } from './sirannon-sqlite.js'
import {
  EXECUTION_TIMEOUTS_FEATURE,
  type InterruptingDatabase,
  timeLimitedBatches,
  timeLimitedStatement,
} from './time-limits.js'

/**
 * Settings for the better-sqlite3 driver.
 *
 * @public
 */
export interface BetterSqlite3Options {
  /**
   * The number of milliseconds that SQLite waits for the database lock before it returns a busy error, which defaults to 5000.
   */
  busyTimeout?: number
  /**
   * The path to the compiled extension that Sirannon uses to stream a backup
   * to a destination that the caller supplies. It defaults to the library in
   * the `@delali/sirannon-vfs-*` package for this platform, when that package
   * is installed. Set it on a platform without a published binary, so that
   * Sirannon streams backups through an extension that you build yourself.
   */
  vfsExtensionPath?: string
  /**
   * Set it to `true` to report the rows that SQLite reads and writes for every
   * statement, through the metrics that `onQueryComplete` receives. The driver
   * then opens databases through `@delali/sirannon-sqlite`, which contains
   * better-sqlite3 built against a SQLite that counts rows. `open` throws
   * `ROW_COUNTS_UNSUPPORTED` when that package or this platform's build is
   * missing.
   */
  rowCounts?: boolean
  /**
   * The path to a build of better-sqlite3's native module against Sirannon's
   * SQLite. It defaults to the file in the `@delali/sirannon-sqlite-*`
   * package for this platform. Set it on a platform without a published
   * build, so that the driver uses a build that you compile from Sirannon's
   * `native/sqlite` directory. The driver reads it only when an option that
   * needs Sirannon's SQLite, such as `rowCounts`, is set.
   */
  sqliteBindingPath?: string
  /**
   * Set it to `true` to open every database through `@delali/sirannon-sqlite`,
   * which contains better-sqlite3 built against SQLite3 Multiple Ciphers, so
   * that a database opened with the `encryption` option keeps every page as
   * AEGIS-256 ciphertext and
   * `changeEncryption` can encrypt, decrypt, or rekey a database. With it unset,
   * the driver keeps the SQLite build that better-sqlite3 bundles and fails an open with a key
   * with `ENCRYPTION_UNSUPPORTED`.
   */
  encryption?: boolean
  /**
   * Set it to `true` so that a call can carry `executionTimeoutMs`. The driver then opens every database through
   * `@delali/sirannon-sqlite`, whose build of better-sqlite3 interrupts a statement once its time limit passes, from
   * one watchdog thread that the process shares. A call without a limit runs as it does without this option. `open`
   * throws `EXECUTION_TIMEOUT_UNSUPPORTED` when that package or this platform's build is missing.
   */
  executionTimeouts?: boolean
  /**
   * Set it to `true` so that a database can open with the `storage` option, which keeps the whole database in an object
   * store and only the pages in use on disk. The driver then opens every database through `@delali/sirannon-sqlite`,
   * whose SQLite can wait for a page from the store. `open` throws `STORAGE_UNSUPPORTED` when that package or the build
   * for this platform is missing.
   */
  objectStorage?: boolean
}

type BetterSqlite3Database = import('better-sqlite3').Database

function plainStatement(stmt: import('better-sqlite3').Statement): SQLiteStatement {
  return {
    async all<T = unknown>(...params: unknown[]): Promise<T[]> {
      return narrowRowsIntegers(stmt.all(...bindableParams(params)) as T[])
    },
    async allRaw<T = unknown>(...params: unknown[]): Promise<T[]> {
      return stmt.all(...bindableParams(params)) as T[]
    },
    async get<T = unknown>(...params: unknown[]): Promise<T | undefined> {
      return narrowRowIntegers(stmt.get(...bindableParams(params)) as T | undefined)
    },
    async allWithColumns(limits, ...params) {
      return readWithColumns(stmt, limits, params)
    },
    async run(...params: unknown[]) {
      const result = stmt.run(...bindableParams(params))
      return {
        changes: Number(result.changes),
        lastInsertRowId: narrowSafeBigInt(result.lastInsertRowid) as number | bigint,
      }
    },
  }
}

function createConnection(opened: OpenedDatabase): SQLiteConnection {
  const { db, taker, capture, interrupting } = opened
  const batchStatementFor = createStatementCache(sql => db.prepare(sql))
  const conn: SQLiteConnection = {
    async exec(sql: string): Promise<void> {
      db.exec(sql)
    },

    async prepare(sql: string): Promise<SQLiteStatement> {
      const stmt = db.prepare(sql)
      const statement = taker ? countingStatement(stmt, taker) : plainStatement(stmt)
      if (interrupting) {
        statement.withTimeLimit = timeLimitMs => timeLimitedStatement(statement, interrupting, timeLimitMs)
      }
      return statement
    },

    async runBatch(sql: string, paramsBatch: readonly unknown[][]) {
      const stmt = batchStatementFor(sql)
      if (taker) return runCountedBatch(stmt, paramsBatch, taker)
      const results = new Array(paramsBatch.length)
      for (let i = 0; i < paramsBatch.length; i++) {
        const result = stmt.run(...bindableParams(paramsBatch[i]))
        results[i] = {
          changes: Number(result.changes),
          lastInsertRowId: narrowSafeBigInt(result.lastInsertRowid) as number | bigint,
        }
      }
      return results
    },

    async runBatchSummary(sql: string, paramsBatch: readonly unknown[][]) {
      const stmt = batchStatementFor(sql)
      if (taker) return runCountedBatchSummary(stmt, paramsBatch, taker)
      let changes = 0
      for (let i = 0; i < paramsBatch.length; i++) {
        changes += Number(stmt.run(...bindableParams(paramsBatch[i])).changes)
      }
      return { rowsLoaded: paramsBatch.length, changes }
    },

    async transaction<T>(fn: (conn: SQLiteConnection) => Promise<T>): Promise<T> {
      await conn.exec('BEGIN')
      try {
        const result = await fn(conn)
        await conn.exec('COMMIT')
        return result
      } catch (err) {
        await rollbackAfterError(conn, err)
        throw err
      }
    },

    async loadExtension(extensionPath: string): Promise<void> {
      await loadThroughRuntime(extensionPath, () => db.loadExtension(extensionPath))
    },

    copyDatabase(request) {
      return copyDatabaseWithBetterSqlite3(db, request)
    },

    async permitSchemaWrites(): Promise<void> {
      db.unsafeMode(true)
    },

    async close(): Promise<void> {
      db.close()
    },
  }

  const { runBatch, runBatchSummary } = conn
  bindDatabasePages(conn, db)
  if (interrupting && runBatch && runBatchSummary) {
    conn.withTimeLimit = timeLimitMs => timeLimitedBatches({ runBatch, runBatchSummary }, interrupting, timeLimitMs)
  }

  if (capture) {
    conn.startChangeCapture = async () => {
      capture.startChangeCapture()
    }
    conn.takeCapturedChanges = async () => capture.takeCapturedChanges()
    conn.stopChangeCapture = async () => {
      capture.stopChangeCapture()
    }
    conn.applyCapturedChanges = async changes => {
      capture.applyChanges(changes)
    }
  }

  return conn
}

interface OpenedDatabase {
  db: BetterSqlite3Database
  taker: RowCountTaker | null
  capture: Pick<
    EncryptingDatabase,
    'startChangeCapture' | 'takeCapturedChanges' | 'stopChangeCapture' | 'applyChanges'
  > | null
  interrupting: InterruptingDatabase | null
}

function sirannonSqliteFeatures(driverOptions: BetterSqlite3Options | undefined): SirannonSqliteFeature[] {
  const features: SirannonSqliteFeature[] = []
  if (driverOptions?.encryption === true) features.push(ENCRYPTION_FEATURE)
  if (driverOptions?.rowCounts === true) features.push(ROW_COUNTS_FEATURE)
  if (driverOptions?.executionTimeouts === true) features.push(EXECUTION_TIMEOUTS_FEATURE)
  if (driverOptions?.objectStorage === true) features.push(OBJECT_STORAGE_FEATURE)
  return features
}

async function openDatabase(
  path: string,
  options: OpenOptions | undefined,
  driverOptions: BetterSqlite3Options | undefined,
  rawKey: Uint8Array | undefined,
): Promise<OpenedDatabase> {
  const readonly = options?.readonly ?? false
  const [first, ...rest] = sirannonSqliteFeatures(driverOptions)
  if (first === undefined) {
    const Database = (await import('better-sqlite3')).default
    return { db: new Database(path, { readonly }), taker: null, capture: null, interrupting: null }
  }
  const sqlite = await loadSirannonSqlite([first, ...rest], driverOptions?.sqliteBindingPath)
  const openConnection = () => new sqlite.Database(path, { readonly, nativeBinding: sqlite.bindingPath })
  const probe = () => probeDatabaseFile(() => openConnection() as unknown as EncryptingDatabase)
  const pathKind = driverOptions?.encryption === true ? classifyDatabasePath(path) : null
  if (pathKind === 'memory' || pathKind === 'unknown') {
    assertKeyFitsFile(path, pathKind === 'unknown' ? probe() : pathKind, rawKey !== undefined)
  }
  const db = openConnection()
  const encrypting = driverOptions?.encryption === true ? (db as unknown as EncryptingDatabase) : null
  try {
    if (encrypting && pathKind === 'file')
      assertKeyFitsFile(path, classifyOpenDatabase(encrypting), rawKey !== undefined)
    if (rawKey !== undefined && encrypting) keyConnection(encrypting, path, rawKey)
    else {
      db.pragma('temp_store = FILE')
    }
    if (driverOptions?.objectStorage === true) {
      bindStoredPages(db as unknown as StoredPagesDatabase, options?.localPagesOnly === true)
    }
  } catch (err) {
    db.close()
    throw err
  }
  return {
    db,
    taker: driverOptions?.rowCounts === true ? new RowCountTaker() : null,
    capture: db as unknown as EncryptingDatabase,
    interrupting: driverOptions?.executionTimeouts === true ? (db as unknown as InterruptingDatabase) : null,
  }
}

/**
 * Returns a driver that opens SQLite databases on Node through the `better-sqlite3` native module.
 *
 * @param driverOptions - The busy timeout, the path to the backup streaming extension, and whether the driver counts the rows that each statement reads and writes.
 * @returns The driver, which you can pass to a `Sirannon` registry.
 *
 * @public
 */
export function betterSqlite3(driverOptions?: BetterSqlite3Options): SQLiteDriver {
  const workerEntry = { specifier: import.meta.url, exportName: 'betterSqlite3', config: driverOptions }
  const rowCounts = driverOptions?.rowCounts === true
  const encryption = driverOptions?.encryption === true
  const executionTimeouts = driverOptions?.executionTimeouts === true
  const objectStorage = driverOptions?.objectStorage === true
  return defineDriver({
    capabilities: {
      multipleConnections: true,
      extensions: true,
      steppedCopy: true,
      rowCounts,
      encryption,
      columnDetails: true,
      executionTimeouts,
    },
    worker: workerEntry,
    files: nodeDatabaseFiles,
    watchDatabaseFile: watchNodeDatabaseFile,
    startWriterHost: async (path, options, hostOptions) => {
      const host = await WriterWorker.start(workerEntry, path, options, {
        ...hostOptions,
        countsRows: rowCounts,
        limitsTime: executionTimeouts,
      })
      return host.connection
    },
    createWriterContext: asyncLocalWriterContext,
    createBackupEngine: driver =>
      nodeBackupEngine(
        nodeStreamingSupport({
          driver,
          uriFilenames: process.env.SQLITE_USE_URI === '1',
          ...(driverOptions?.vfsExtensionPath === undefined ? {} : { extensionPath: driverOptions.vfsExtensionPath }),
        }),
      ),
    resolveExtensionPath: nodeResolveExtensionPath,
    ...(objectStorage ? { createStorageEngine: storageEngineFactory(driverOptions?.sqliteBindingPath) } : {}),
    async open(path, options) {
      const rawKey = options?.encryption?.key
      if (rawKey !== undefined && !encryption) {
        throw new EncryptionError(
          'The better-sqlite3 driver opens encrypted databases only when you create it with betterSqlite3({ encryption: true })',
          'ENCRYPTION_UNSUPPORTED',
        )
      }
      const opened = await openDatabase(path, options, driverOptions, rawKey)
      const { db } = opened
      try {
        db.defaultSafeIntegers(true)
        if (options?.walMode !== false) db.pragma('journal_mode = WAL')
        db.pragma(`synchronous = ${synchronousPragmaValue(options?.synchronous)}`)
        db.pragma('foreign_keys = ON')
        db.pragma(`busy_timeout = ${driverOptions?.busyTimeout ?? 5000}`)
        if (options?.walAutoCheckpoint !== undefined) {
          db.pragma(`wal_autocheckpoint = ${Math.trunc(options.walAutoCheckpoint)}`)
        }
      } catch (err) {
        db.close()
        throw err
      }
      const connection = createConnection(opened)
      return rawKey === undefined ? connection : reportEncryptedPageFailures(connection)
    },
  })
}
