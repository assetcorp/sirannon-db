import BetterSqlite3 = require('better-sqlite3')

declare namespace Database {
  interface SirannonDatabase extends BetterSqlite3.Database {
    /**
     * Returns up to 16 header bytes through SQLite's open file handle, before a key or a schema read.
     *
     * @returns The header bytes, or `null` for a database without a file handle.
     */
    readFileHeader(): Buffer | null
    /**
     * Connects this connection to the stored pages of its file, so that a read of an absent page waits for its fetch.
     *
     * @returns `true` for a file in object storage mode that this process holds open, and `false` for any other file.
     */
    bindStoredPages(): boolean
    /**
     * Chooses whether a statement on this connection fails with `SQLITE_IOERR_VNODE` at a page that the disk lacks.
     *
     * @param localOnly - `true` to fail, and `false` to wait for the page.
     * @returns `true` for a file in object storage mode, and `false` for any other file.
     */
    readLocalPagesOnly(localOnly: boolean): boolean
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
