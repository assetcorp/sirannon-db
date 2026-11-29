import BetterSqlite3 = require('better-sqlite3')

declare namespace Database {
  interface SirannonDatabase extends BetterSqlite3.Database {
    /**
     * Returns up to 16 header bytes through SQLite's open file handle, before a key or a schema read.
     *
     * @returns The header bytes, or `null` for a database without a file handle.
     */
    readFileHeader(): Buffer | null
    key(rawKey: Uint8Array): this
    startChangeCapture(): this
    takeCapturedChanges(): Buffer
    stopChangeCapture(): this
    applyChanges(changes: Uint8Array): this
    /**
     * Calls a function and returns what it returns, interrupting the statement that runs on this connection once the
     * time limit passes, so that the statement fails with `SQLITE_INTERRUPT`.
     *
     * @param timeLimitMs - The milliseconds that the call can take, above 0 and at most 2147483647.
     * @param call - The function that executes statements on this connection.
     * @returns What `call` returns.
     */
    runWithTimeLimit<T>(timeLimitMs: number, call: () => T): T
  }
}

declare const Database: {
  new (filename?: string | Buffer, options?: BetterSqlite3.Options): Database.SirannonDatabase
  (filename?: string | Buffer, options?: BetterSqlite3.Options): Database.SirannonDatabase
  prototype: Database.SirannonDatabase
  SqliteError: typeof BetterSqlite3.SqliteError
  bindingPath(): string | null
}

export = Database
