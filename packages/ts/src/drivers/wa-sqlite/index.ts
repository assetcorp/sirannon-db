import { defineDriver } from '../../core/driver/define.js'
import { assertHoldsStatement } from '../../core/driver/statement-text.js'
import { synchronousPragmaValue } from '../../core/driver/synchronous.js'
import type { SQLiteConnection, SQLiteDriver, SQLiteStatement } from '../../core/driver/types.js'
import { refuseEncryptedOpen } from '../../core/encryption/errors.js'
import { ExtensionError } from '../../core/errors.js'
import { rollbackAfterError } from '../../core/writer-transaction.js'
import { bindStatement } from './bind.js'
import { readWithColumns } from './column-reads.js'
import { readColumn } from './read.js'

const SQLITE_ROW = 100

/**
 * Settings for the browser driver built on wa-sqlite.
 *
 * @public
 */
export interface WaSqliteOptions {
  /**
   * The virtual file system that stores the database in the browser, which defaults to `IDBBatchAtomicVFS`.
   */
  vfs?: 'IDBBatchAtomicVFS' | 'AccessHandlePoolVFS'
}

/**
 * Returns a driver that opens SQLite databases in the browser through the wa-sqlite WebAssembly build.
 *
 * @param driverOptions - The virtual file system that stores the database.
 * @returns The driver, which you can pass to a `Sirannon` registry.
 *
 * @public
 */
export function waSqlite(driverOptions?: WaSqliteOptions): SQLiteDriver {
  return defineDriver({
    capabilities: {
      multipleConnections: false,
      extensions: false,
      steppedCopy: false,
      rowCounts: false,
      encryption: false,
      columnDetails: true,
    },
    async open(path, options) {
      refuseEncryptedOpen('wa-sqlite', options)
      const { default: SQLiteESMFactory } = await import('wa-sqlite/dist/wa-sqlite-async.mjs')
      const { Factory } = await import('wa-sqlite')

      const module = await SQLiteESMFactory()
      const sqlite3 = Factory(module)

      const vfsName = driverOptions?.vfs ?? 'IDBBatchAtomicVFS'
      if (vfsName === 'AccessHandlePoolVFS') {
        const { AccessHandlePoolVFS } = await import('./vendor/vfs.js')
        const vfs = new AccessHandlePoolVFS(path)
        await vfs.isReady
        sqlite3.vfs_register(vfs, true)
      } else {
        const { IDBBatchAtomicVFS } = await import('./vendor/vfs.js')
        const vfs = new IDBBatchAtomicVFS(path)
        await vfs.isReady
        sqlite3.vfs_register(vfs, true)
      }

      const db = await sqlite3.open_v2(path)
      if (options?.walMode !== false) {
        try {
          await sqlite3.exec(db, 'PRAGMA journal_mode = WAL')
        } catch {}
      }
      await sqlite3.exec(db, `PRAGMA synchronous = ${synchronousPragmaValue(options?.synchronous)}`)
      await sqlite3.exec(db, 'PRAGMA foreign_keys = ON')
      if (options?.walAutoCheckpoint !== undefined) {
        await sqlite3.exec(db, `PRAGMA wal_autocheckpoint = ${Math.trunc(options.walAutoCheckpoint)}`)
      }

      async function execStatements(
        sql: string,
        params?: unknown[],
      ): Promise<{ columns: string[]; rows: unknown[][]; changes: number; lastRowId: number | bigint }> {
        const columns: string[] = []
        const rows: unknown[][] = []
        let changes = 0
        let lastRowId: number | bigint = 0

        for await (const stmt of sqlite3.statements(db, sql)) {
          if (params && params.length > 0) bindStatement(sqlite3, module, stmt, params)

          const cols = sqlite3.column_names(stmt)
          if (cols.length > 0 && columns.length === 0) {
            columns.push(...cols)
          }

          while ((await sqlite3.step(stmt)) === SQLITE_ROW) {
            const row: unknown[] = []
            for (let i = 0; i < cols.length; i++) {
              row.push(readColumn(sqlite3, module, stmt, i))
            }
            rows.push(row)
          }
        }

        changes = sqlite3.changes(db)
        let rowIdCaptured = false
        await sqlite3.exec(db, 'SELECT last_insert_rowid()', (row: unknown[]) => {
          if (!rowIdCaptured && row[0] !== undefined) {
            lastRowId = row[0] as number | bigint
            rowIdCaptured = true
          }
        })
        return { columns, rows, changes, lastRowId }
      }

      const conn: SQLiteConnection = {
        async exec(sql: string): Promise<void> {
          await sqlite3.exec(db, sql)
        },

        async prepare(sql: string): Promise<SQLiteStatement> {
          assertHoldsStatement(sql)
          return {
            async all<T = unknown>(...params: unknown[]): Promise<T[]> {
              const result = await execStatements(sql, params)
              return result.rows.map(row => {
                const obj: Record<string, unknown> = {}
                for (let i = 0; i < result.columns.length; i++) {
                  obj[result.columns[i]] = row[i]
                }
                return obj as T
              })
            },

            async get<T = unknown>(...params: unknown[]): Promise<T | undefined> {
              const result = await execStatements(sql, params)
              if (result.rows.length === 0) return undefined
              const obj: Record<string, unknown> = {}
              for (let i = 0; i < result.columns.length; i++) {
                obj[result.columns[i]] = result.rows[0][i]
              }
              return obj as T
            },

            async allWithColumns(limits, ...params) {
              return readWithColumns(sqlite3, module, db, sql, params, limits)
            },

            async run(...params: unknown[]) {
              const result = await execStatements(sql, params)
              return {
                changes: result.changes,
                lastInsertRowId: result.lastRowId,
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
          throw new ExtensionError(
            extensionPath,
            'wa-sqlite runs SQLite compiled to WebAssembly, which carries no dynamic loading call, so a browser loads no compiled extension',
          )
        },

        async close(): Promise<void> {
          sqlite3.close(db)
        },
      }

      return conn
    },
  })
}
