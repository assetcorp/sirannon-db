import { createRequire } from 'node:module'
import { StorageError } from '../core/storage/errors.js'
import type { EncryptingDatabase } from '../drivers/better-sqlite3/encryption.js'
import { OBJECT_STORAGE_FEATURE, type StoredPagesDatabase } from '../drivers/better-sqlite3/object-storage.js'
import { loadSirannonSqlite } from '../drivers/better-sqlite3/sirannon-sqlite.js'

export const PAGE_ABSENT_CODE = 'SQLITE_IOERR_VNODE'
export const STORE_UNAVAILABLE_CODE = 'SQLITE_IOERR_AUTH'
export const STORED_PAGE_CORRUPT_CODE = 'SQLITE_IOERR_DATA'
export const FILES_REPLACED_CODE = 'SQLITE_IOERR_DELETE_NOENT'
export const FILES_REPLACED_NUMBER = 5898

const STORE_UNAVAILABLE_NUMBER = 7178
const STORED_PAGE_CORRUPT_NUMBER = 8202
const SPACE_NOT_FREED_NUMBER = 8458
const FILES_IN_USE_NUMBER = 5

/**
 * Pages that the native layer reads from the file for an upload.
 *
 * @internal
 */
export interface CollectedPages {
  pages: Uint32Array
  digests: Buffer
  interior: Buffer
  data: Buffer
}

/**
 * How many pages of a database the disk holds, and how many of them wait for an upload.
 *
 * @internal
 */
export interface NativePagesStatus {
  pageSize: number
  pages: number
  stored: number
  /** The disk space of the uploaded pages, in pages. It is above `stored` where the file system frees larger blocks. */
  cached: number
  pending: number
  backlog: number
  logFrames: number
  logFramesCopied: number
  verified: boolean
}

/**
 * How the native layer opens a database file: from its page map, from an ordinary SQLite file whose pages all wait for
 * an upload, from a root with every page absent, as an empty file, or for reads while another process writes to it.
 *
 * @internal
 */
export const NATIVE_OPEN = { recorded: 0, localFile: 1, root: 2, empty: 3, readOnly: 4 } as const

/**
 * The native layer under SQLite that serves the pages of one stored database and asks for the ones that the disk lacks.
 *
 * @internal
 */
export interface NativePages {
  takeRequests(): Uint32Array
  install(pages: Uint32Array, data: Buffer, digests: Buffer, allInterior: boolean, removals: bigint): Promise<Buffer>
  /** Keeps each fetched page whose digest is the same in a newer root, and returns 1 for it and 0 for any other page. */
  keepUnchanged(pages: Uint32Array, digests: Buffer, removals: bigint): Buffer
  /** Returns a count that grows before any page leaves the disk, and throws once other files replace these. */
  readRemovals(): bigint
  /** Makes each statement that waits for one of the pages look for it again, and ask for it when it is absent. */
  recheck(pages: Uint32Array): void
  fail(pages: Uint32Array, code: number): void
  collect(limit: number, withData: boolean, withBacklog: boolean): Promise<CollectedPages>
  describe(pages: Uint32Array, data: Buffer): Promise<Pick<CollectedPages, 'digests' | 'interior'>>
  settle(pages: Uint32Array, stored: boolean): void
  candidates(limit: number, interior: boolean): Uint32Array
  remove(pages: Uint32Array, digests?: Buffer): Promise<number>
  findAbsent(from: number, limit: number): Uint32Array
  flush(): Promise<void>
  holdCheckpoints(): boolean
  releaseCheckpoints(): void
  limitPending(pages: number): void
  /** Limits the fetched pages of a file that another process writes to, and removes all of them for zero bytes. */
  limitCache(bytes: number): void
  restoreLocalFile(): Promise<void>
  status(): NativePagesStatus
  abandon(): void
  close(): Promise<void>
}

/**
 * Opens {@link NativePages} for a database file.
 *
 * @internal
 */
export interface NativePagesConstructor {
  new (path: string, mode: number, pageSize: number, pages: number, wake: () => void): NativePages
  isStored(path: string): boolean
}

/**
 * The native layer of one SQLite build.
 *
 * @internal
 */
export interface NativeLayer {
  Native: NativePagesConstructor
  /**
   * Gives the key of an encrypted database to the open {@link NativePages} of its file, which needs the key to tell the
   * pages with the paths to rows from the pages with rows. The disk holds the first page of the file.
   *
   * @param path - The path of the database file.
   * @param key - The 32-byte key.
   */
  bindPageKey(path: string, key: Uint8Array): void
}

type KeyedDatabase = Pick<EncryptingDatabase, 'key' | 'close'> & Pick<StoredPagesDatabase, 'bindStoredPages'>

/**
 * Loads the native layer from the SQLite build that the driver uses.
 *
 * @param bindingPath - The path of a build that you compile, or `undefined` for the build in this platform's package.
 * @returns The native layer.
 * @internal
 */
export async function loadNativeLayer(bindingPath: string | undefined): Promise<NativeLayer> {
  const sqlite = await loadSirannonSqlite([OBJECT_STORAGE_FEATURE], bindingPath)
  const addon = createRequire(import.meta.url)(sqlite.bindingPath) as { StoredPages: NativePagesConstructor }
  return {
    Native: addon.StoredPages,
    bindPageKey(path, key) {
      const db = new sqlite.Database(path, { nativeBinding: sqlite.bindingPath }) as unknown as KeyedDatabase
      try {
        db.key(key)
        db.bindStoredPages()
      } finally {
        db.close()
      }
    },
  }
}

/**
 * Returns the SQLite result code of a failure of the native layer.
 *
 * @param error - The failure.
 * @returns The extended result code, or `null` for any other error.
 * @internal
 */
export function sqliteNumberOf(error: unknown): number | null {
  const { sqliteCode } = (error ?? {}) as { sqliteCode?: unknown }
  return typeof sqliteCode === 'number' ? sqliteCode : null
}

/**
 * Returns the SQLite result code that a statement fails with when Sirannon cannot fetch its pages.
 *
 * @param error - The failure of the fetch.
 * @returns The result code for {@link NativePages.fail}.
 * @internal
 */
export function fetchFailureNumber(error: unknown): number {
  if (sqliteNumberOf(error) === FILES_REPLACED_NUMBER) return FILES_REPLACED_NUMBER
  return error instanceof StorageError && error.code === 'STORAGE_CORRUPT'
    ? STORED_PAGE_CORRUPT_NUMBER
    : STORE_UNAVAILABLE_NUMBER
}

/**
 * Calls the native layer and replaces its failure with one that a caller can act on.
 *
 * @param path - The path of the database file.
 * @param call - The call to the native layer.
 * @returns What the call returns.
 * @throws A `StorageError` with `STORAGE_UNSUPPORTED` when the file system cannot free the space of a page, and with
 * `STORAGE_CONFLICT` when another process has the files open.
 * @internal
 */
export async function withNativeFailures<T>(path: string, call: () => T | Promise<T>): Promise<T> {
  try {
    return await call()
  } catch (err) {
    const sqliteCode = sqliteNumberOf(err)
    if (sqliteCode === SPACE_NOT_FREED_NUMBER) {
      throw new StorageError(
        `The file system that holds ${path} cannot free the space of single pages, so object storage mode cannot use it`,
        'STORAGE_UNSUPPORTED',
        err,
      )
    }
    if (sqliteCode === FILES_IN_USE_NUMBER) {
      throw new StorageError(
        `Another process or another registry has the stored database at ${path} open`,
        'STORAGE_CONFLICT',
        err,
      )
    }
    throw err
  }
}
