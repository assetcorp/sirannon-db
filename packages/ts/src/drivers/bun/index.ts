/// <reference path="./bun-sqlite.d.ts" />
import { resolve } from 'node:path'
import { defineDriver } from '../../core/driver/define.js'
import { loadThroughRuntime } from '../../core/driver/extension.js'
import { assertHoldsStatement } from '../../core/driver/statement-text.js'
import { synchronousPragmaValue } from '../../core/driver/synchronous.js'
import type { SQLiteConnection, SQLiteDriver, SQLiteStatement } from '../../core/driver/types.js'
import { bindableParams, narrowRowIntegers, narrowRowsIntegers, narrowSafeBigInt } from '../../core/driver/values.js'
import { refuseEncryptedOpen } from '../../core/encryption/errors.js'
import { rollbackAfterError } from '../../core/writer-transaction.js'
import { asyncLocalWriterContext } from '../async-local-writer-context.js'
import { watchNodeDatabaseFile } from '../node-file-watch.js'
import { readWithColumns } from './column-reads.js'

/**
 * Settings for the driver built on Bun's built-in SQLite.
 *
 * @public
 */
export interface BunSqliteOptions {
  /**
   * The number of milliseconds that SQLite waits for the database lock before it returns a busy error, which defaults to 5000.
   */
  busyTimeout?: number
}

/**
 * Returns a driver that opens SQLite databases through `bun:sqlite`, which is built into the Bun runtime.
 *
 * The driver opens each connection with `safeIntegers`, so SQLite returns every
 * integer as a `bigint`, and the driver converts each one within the safe range
 * back to a `number`. A value beyond `Number.MAX_SAFE_INTEGER` therefore stays exact.
 *
 * @param driverOptions - The busy timeout for each connection.
 * @returns The driver, which you can pass to a `Sirannon` registry under Bun.
 *
 * @public
 */
export function bunSqlite(driverOptions?: BunSqliteOptions): SQLiteDriver {
  return defineDriver({
    capabilities: {
      multipleConnections: true,
      extensions: true,
      steppedCopy: false,
      rowCounts: false,
      encryption: false,
      columnDetails: true,
    },
    resolveExtensionPath: extensionPath => resolve(extensionPath),
    createWriterContext: asyncLocalWriterContext,
    watchDatabaseFile: watchNodeDatabaseFile,
    async open(path, options) {
      refuseEncryptedOpen('bun:sqlite', options)
      const { Database } = await import('bun:sqlite')
      const db = new Database(path, { readonly: options?.readonly ?? false, safeIntegers: true, strict: true })
      if (options?.walMode !== false) {
        db.run('PRAGMA journal_mode = WAL')
        db.query('PRAGMA schema_version').get()
      }
      db.run(`PRAGMA synchronous = ${synchronousPragmaValue(options?.synchronous)}`)
      db.run('PRAGMA foreign_keys = ON')
      db.run(`PRAGMA busy_timeout = ${driverOptions?.busyTimeout ?? 5000}`)
      if (options?.walAutoCheckpoint !== undefined) {
        db.run(`PRAGMA wal_autocheckpoint = ${Math.trunc(options.walAutoCheckpoint)}`)
      }

      const conn: SQLiteConnection = {
        async exec(sql: string): Promise<void> {
          db.run(sql)
        },

        async prepare(sql: string): Promise<SQLiteStatement> {
          assertHoldsStatement(sql)
          const stmt = db.query(sql)
          return {
            async all<T = unknown>(...params: unknown[]): Promise<T[]> {
              return narrowRowsIntegers(stmt.all(...bindableParams(params)) as T[])
            },
            async allRaw<T = unknown>(...params: unknown[]): Promise<T[]> {
              return stmt.all(...bindableParams(params)) as T[]
            },
            async get<T = unknown>(...params: unknown[]): Promise<T | undefined> {
              return narrowRowIntegers((stmt.get(...bindableParams(params)) as T | null) ?? undefined)
            },
            async allWithColumns(limits, ...params) {
              const uncached = db.prepare(sql)
              try {
                return readWithColumns(uncached, limits, params)
              } finally {
                uncached.finalize()
              }
            },
            async run(...params: unknown[]) {
              stmt.run(...bindableParams(params))
              const changesStmt = db.query('SELECT changes() AS changes, last_insert_rowid() AS lastId')
              const info = changesStmt.get() as { changes: number | bigint; lastId: number | bigint }
              return {
                changes: Number(info.changes),
                lastInsertRowId: narrowSafeBigInt(info.lastId) as number | bigint,
              }
            },
          }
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
          await loadThroughRuntime(extensionPath, () => db.loadExtension(extensionPath))
        },

        async close(): Promise<void> {
          db.close()
        },
      }

      return conn
    },
  })
}
