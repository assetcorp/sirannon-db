import { createRequire } from 'node:module'
import { defineDriver } from '../../core/driver/define.js'
import { loadThroughRuntime } from '../../core/driver/extension.js'
import { createStatementCache } from '../../core/driver/statement-cache.js'
import { synchronousPragmaValue } from '../../core/driver/synchronous.js'
import type { SQLiteConnection, SQLiteDriver, SQLiteStatement } from '../../core/driver/types.js'
import { bindableParams, narrowRowIntegers, narrowRowsIntegers, narrowSafeBigInt } from '../../core/driver/values.js'
import { refuseEncryptedOpen } from '../../core/encryption/errors.js'
import { ExtensionError } from '../../core/errors.js'
import { WriterWorker } from '../../core/worker/host.js'
import { rollbackAfterError } from '../../core/writer-transaction.js'
import { asyncLocalWriterContext } from '../async-local-writer-context.js'
import { watchNodeDatabaseFile } from '../node-file-watch.js'
import { nodeBackupEngine, nodeResolveExtensionPath, nodeStreamingSupport } from '../node-runtime.js'
import { nodeReportsColumnDetails, readWithColumns } from './column-reads.js'
import { copyDatabaseWithNodeSqlite } from './copy.js'
import { allReadsKeepStaleColumns, readAllRows } from './stale-columns.js'
import { prepareStatement } from './statement-text.js'

/**
 * Settings for the driver built on Node's built-in SQLite module.
 *
 * @public
 */
export interface NodeSqliteOptions {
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
}

const FIRST_NODE_MAJOR_THAT_OPENS_A_COPY_BY_URI = 23

function parsesBackupUris(): boolean {
  return Number.parseInt(process.versions.node, 10) >= FIRST_NODE_MAJOR_THAT_OPENS_A_COPY_BY_URI
}

function carriesSteppedBackupCall(): boolean {
  try {
    return typeof createRequire(import.meta.url)('node:sqlite').backup === 'function'
  } catch {
    return false
  }
}

/**
 * Returns a driver that opens SQLite databases through Node's built-in `node:sqlite` module, so your project installs no native dependency.
 *
 * @param driverOptions - The busy timeout and the path to the backup streaming extension.
 * @returns The driver, which you can pass to a `Sirannon` registry.
 *
 * @public
 */
export function nodeSqlite(driverOptions?: NodeSqliteOptions): SQLiteDriver {
  const workerEntry = { specifier: import.meta.url, exportName: 'nodeSqlite', config: driverOptions }
  const columnDetails = nodeReportsColumnDetails()
  return defineDriver({
    capabilities: {
      multipleConnections: true,
      extensions: true,
      steppedCopy: carriesSteppedBackupCall(),
      rowCounts: false,
      encryption: false,
      columnDetails,
    },
    worker: workerEntry,
    startWriterHost: async (path, options, hostOptions) => {
      const host = await WriterWorker.start(workerEntry, path, options, hostOptions)
      return host.connection
    },
    createWriterContext: asyncLocalWriterContext,
    createBackupEngine: driver =>
      nodeBackupEngine(
        nodeStreamingSupport({
          driver,
          uriFilenames: parsesBackupUris(),
          ...(driverOptions?.vfsExtensionPath === undefined ? {} : { extensionPath: driverOptions.vfsExtensionPath }),
        }),
      ),
    resolveExtensionPath: nodeResolveExtensionPath,
    watchDatabaseFile: watchNodeDatabaseFile,
    async open(path, options) {
      refuseEncryptedOpen('node:sqlite', options)
      const { DatabaseSync } = await import('node:sqlite')
      const stepEachRow = allReadsKeepStaleColumns(DatabaseSync)
      const db = new DatabaseSync(path, { readOnly: options?.readonly ?? false, allowExtension: true })
      db.enableLoadExtension?.(false)
      if (options?.walMode !== false) db.exec('PRAGMA journal_mode = WAL')
      db.exec(`PRAGMA synchronous = ${synchronousPragmaValue(options?.synchronous)}`)
      db.exec('PRAGMA foreign_keys = ON')
      db.exec(`PRAGMA busy_timeout = ${driverOptions?.busyTimeout ?? 5000}`)
      if (options?.walAutoCheckpoint !== undefined) {
        db.exec(`PRAGMA wal_autocheckpoint = ${Math.trunc(options.walAutoCheckpoint)}`)
      }

      const batchStatementFor = createStatementCache(sql => prepareStatement(db, sql))

      const conn: SQLiteConnection = {
        async exec(sql: string): Promise<void> {
          db.exec(sql)
        },

        async prepare(sql: string): Promise<SQLiteStatement> {
          const stmt = prepareStatement(db, sql)
          const statement: SQLiteStatement = {
            async all<T = unknown>(...params: unknown[]): Promise<T[]> {
              return narrowRowsIntegers(readAllRows(stmt, stepEachRow, bindableParams(params)) as T[])
            },
            async allRaw<T = unknown>(...params: unknown[]): Promise<T[]> {
              return readAllRows(stmt, stepEachRow, bindableParams(params)) as T[]
            },
            async get<T = unknown>(...params: unknown[]): Promise<T | undefined> {
              return narrowRowIntegers(
                stmt.get(...(bindableParams(params) as Parameters<typeof stmt.get>)) as T | undefined,
              )
            },
            async run(...params: unknown[]) {
              const result = stmt.run(...(bindableParams(params) as Parameters<typeof stmt.run>)) as {
                changes: number | bigint
                lastInsertRowid: number | bigint
              }
              return {
                changes: Number(result.changes),
                lastInsertRowId: narrowSafeBigInt(result.lastInsertRowid) as number | bigint,
              }
            },
          }
          if (columnDetails)
            statement.allWithColumns = async (limits, ...params) => readWithColumns(stmt, limits, params)
          return statement
        },

        async runBatch(sql: string, paramsBatch: readonly unknown[][]) {
          const stmt = batchStatementFor(sql)
          const results = new Array(paramsBatch.length)
          for (let i = 0; i < paramsBatch.length; i++) {
            const result = stmt.run(...(bindableParams(paramsBatch[i]) as Parameters<typeof stmt.run>)) as {
              changes: number | bigint
              lastInsertRowid: number | bigint
            }
            results[i] = {
              changes: Number(result.changes),
              lastInsertRowId: narrowSafeBigInt(result.lastInsertRowid) as number | bigint,
            }
          }
          return results
        },

        async runBatchSummary(sql: string, paramsBatch: readonly unknown[][]) {
          const stmt = batchStatementFor(sql)
          let changes = 0
          for (let i = 0; i < paramsBatch.length; i++) {
            const result = stmt.run(...(bindableParams(paramsBatch[i]) as Parameters<typeof stmt.run>)) as {
              changes: number | bigint
            }
            changes += Number(result.changes)
          }
          return { rowsLoaded: paramsBatch.length, changes }
        },

        async transaction<T>(fn: (c: SQLiteConnection) => Promise<T>): Promise<T> {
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
          if (typeof db.loadExtension !== 'function' || typeof db.enableLoadExtension !== 'function') {
            throw new ExtensionError(
              extensionPath,
              `Node's built-in SQLite module on ${process.version} carries no extension loading call`,
            )
          }
          await loadThroughRuntime(extensionPath, () => {
            db.enableLoadExtension(true)
            try {
              db.loadExtension(extensionPath)
            } finally {
              db.enableLoadExtension(false)
            }
          })
        },

        copyRunsOffCallerThread: true,

        copyDatabase(request) {
          return copyDatabaseWithNodeSqlite(db, request)
        },

        async close(): Promise<void> {
          db.close()
        },
      }

      return conn
    },
  })
}
