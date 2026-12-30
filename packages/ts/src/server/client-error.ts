import type { SirannonError } from '../core/errors.js'

/**
 * The message that the server sends a client for an error from outside Sirannon, because such an error can include
 * file paths and other details of the server's machine.
 *
 * @internal
 */
export const UNEXPECTED_ERROR_MESSAGE = 'An unexpected error occurred'

const OPTIONAL_PACKAGE_MISSING = 'The server is missing an optional package that this request needs'

const FIXED_CLIENT_MESSAGES: ReadonlyMap<string, string> = new Map([
  ['EXECUTION_TIMEOUT', 'The statement ran past its execution time limit, and its transaction rolled back'],
  ['DATABASE_OPEN_FAILED', 'The server could not open this database'],
  ['EXTENSION_ERROR', 'The server could not load a SQLite extension that this database needs'],
  [
    'ROW_COUNTS_UNSUPPORTED',
    "The server's SQLite build cannot count rows, so it opens no database that needs row counts",
  ],
  ['EXECUTION_TIMEOUT_UNSUPPORTED', "The server's SQLite driver cannot stop a statement at a time limit"],
  ['SERVER_DEPENDENCY_MISSING', OPTIONAL_PACKAGE_MISSING],
  ['TRANSPORT_DEPENDENCY_MISSING', OPTIONAL_PACKAGE_MISSING],
  ['COORDINATOR_DEPENDENCY_MISSING', OPTIONAL_PACKAGE_MISSING],
  ['ENCRYPTION_UNSUPPORTED', "The server's SQLite driver cannot encrypt a database"],
  ['INVALID_ENCRYPTION_KEY', 'The encryption key for this database is not a 32-byte key'],
  ['ENCRYPTION_KEY_UNAVAILABLE', 'The server could not obtain the encryption key for this database'],
  ['ENCRYPTION_KEY_MISSING', 'This database is encrypted, and the server opened it without a key'],
  ['ENCRYPTION_KEY_REJECTED', 'The key that the server holds does not open this database'],
  ['DATABASE_NOT_ENCRYPTED', 'This database is not encrypted, and the server opened it with a key'],
  ['ENCRYPTED_PAGE_CORRUPT', 'A page of this encrypted database failed its integrity check'],
  ['ENCRYPTION_REQUIRED', 'An encrypted node sends no data to a node that holds a plaintext database'],
  ['ENCRYPTION_CHANGE_IN_PROGRESS', 'A key change is running on this database'],
  ['ENCRYPTION_CHANGE_ABORTED', 'The key change stopped and left the database under its current key'],
  ['COMPACTION_UNSUPPORTED', "The server's SQLite driver cannot compact this database"],
  ['COMPACTION_IN_PROGRESS', 'A compaction is running on this database'],
  ['COMPACTION_ABORTED', 'The compaction stopped and left the database file unchanged'],
  ['BACKUP_ERROR', 'The backup failed on the server'],
  ['BACKUP_DESTINATION_ERROR', 'The backup destination failed the request'],
  ['INVALID_STORAGE', 'The object storage settings of this database are not valid'],
  ['STORAGE_UNSUPPORTED', "The server's SQLite driver cannot keep this database in an object store"],
  ['STORAGE_REQUIRED', 'This database is in an object store, and the server has no storage settings for it'],
  ['STORAGE_UNAVAILABLE', 'The object store that holds this database is out of reach of the server'],
  ['STORAGE_PAGE_ABSENT', 'The disk of the server lacks a page of this database that the request needs'],
  ['STORAGE_PENDING_LIMIT', 'This database accepts no write until the server uploads its waiting writes'],
  ['STORAGE_CORRUPT', 'The object store holds data of this database that fails its integrity check'],
  ['STORAGE_CONFLICT', 'Another database or another server uses the place of this database in the object store'],
])

/**
 * Returns the message that the server sends a client for an error. An error that reports how the server itself is
 * set up, such as a database file that fails to open, a missing package, or a SQLite build that cannot count rows,
 * includes server file paths in its message, so the client receives a fixed message for its code, and the operator
 * keeps the full message on the error. A statement that runs past its execution time limit also gets a fixed
 * message, because the driver's message for it varies with where SQLite stopped the statement.
 *
 * @param err - The error that the request raised.
 * @returns The message to send.
 * @internal
 */
export function clientErrorMessage(err: SirannonError): string {
  return clientMessageFor(err)
}

/**
 * Returns the message that the server sends a client for an error that the server recorded as a code and a message,
 * which is the fixed message for its code where the recorded message can name server files.
 *
 * @param error - The recorded code and message.
 * @returns The message to send.
 * @internal
 */
export function clientMessageFor(error: { code: string; message: string }): string {
  return FIXED_CLIENT_MESSAGES.get(error.code) ?? error.message
}

/**
 * Returns whether the server can send a client the details of an error, which holds for every error except one that
 * the client receives a fixed message for.
 *
 * @param err - The error that the request raised.
 * @returns `true` when the error's details can reach the client.
 * @internal
 */
export function sharesErrorDetails(err: SirannonError): boolean {
  return !FIXED_CLIENT_MESSAGES.has(err.code)
}
