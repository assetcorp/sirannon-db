import { mapConnectionErrors } from '../driver/error-mapping.js'
import type { SQLiteConnection } from '../driver/types.js'
import { SirannonError } from '../errors.js'
import { EncryptionError } from './errors.js'

const PAGE_AUTHENTICATION_FAILURE_CODE = /^SQLITE_(CORRUPT|NOTADB)/
const PAGE_AUTHENTICATION_FAILURE_MESSAGE = /database disk image is malformed|file is not a database/i
const PAGE_CORRUPT_MESSAGE =
  'A page of the encrypted database failed its authentication check, so Sirannon returned no rows from it. The file was changed or damaged outside SQLite; restore it from a backup'

function failsPageAuthentication(err: unknown): boolean {
  if (err instanceof SirannonError || typeof err !== 'object' || err === null) return false
  const { code, message } = err as { code?: unknown; message?: unknown }
  if (typeof code === 'string' && PAGE_AUTHENTICATION_FAILURE_CODE.test(code)) return true
  return typeof message === 'string' && PAGE_AUTHENTICATION_FAILURE_MESSAGE.test(message)
}

function asPageError(err: unknown): EncryptionError | null {
  return failsPageAuthentication(err) ? new EncryptionError(PAGE_CORRUPT_MESSAGE, 'ENCRYPTED_PAGE_CORRUPT', err) : null
}

/**
 * Returns a connection that reports every SQLite page authentication failure on an encrypted database as an
 * `EncryptionError` with `ENCRYPTED_PAGE_CORRUPT`, so that a caller never mistakes a damaged page for an ordinary
 * query error.
 *
 * @param connection - A connection that a driver opened under a key.
 * @returns A connection with the same members, whose failures carry the encryption code.
 * @internal
 */
export function reportEncryptedPageFailures(connection: SQLiteConnection): SQLiteConnection {
  return mapConnectionErrors(connection, asPageError)
}
