import { createRequire } from 'node:module'
import { StorageError } from '../core/storage/errors.js'
import { OBJECT_STORAGE_FEATURE } from '../drivers/better-sqlite3/object-storage.js'
import { loadSirannonSqlite } from '../drivers/better-sqlite3/sirannon-sqlite.js'

export const PAGE_ABSENT_CODE = 'SQLITE_IOERR_VNODE'
export const STORE_UNAVAILABLE_CODE = 'SQLITE_IOERR_AUTH'
export const STORED_PAGE_CORRUPT_CODE = 'SQLITE_IOERR_DATA'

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
  pending: number
  backlog: number
  logFrames: number
  logFramesCopied: number
  verified: boolean
}

/**
 * How the native layer opens a database file: from its page map, from an ordinary SQLite file whose pages all wait for
 * an upload, from a root with every page absent, or as an empty file.
 *
 * @internal
 */
export const NATIVE_OPEN = { recorded: 0, localFile: 1, root: 2, empty: 3 } as const

/**
 * The native layer under SQLite that serves the pages of one stored database and asks for the ones that the disk lacks.
 *
 * @internal
 */
export interface NativePages {
  takeRequests(): Uint32Array
  install(pages: Uint32Array, data: Buffer, digests: Buffer, allInterior: boolean): Promise<Buffer>
  fail(pages: Uint32Array, code: number): void
  collect(limit: number, withData: boolean, withBacklog: boolean): Promise<CollectedPages>
  settle(pages: Uint32Array, stored: boolean): void
  candidates(limit: number, interior: boolean): Uint32Array
  remove(pages: Uint32Array, digests?: Buffer): Promise<number>
  findAbsent(from: number, limit: number): Uint32Array
  flush(): Promise<void>
  holdCheckpoints(): boolean
  releaseCheckpoints(): void
  limitPending(pages: number): void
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
 * Loads the native layer from the SQLite build that the driver uses.
 *
 * @param bindingPath - The path of a build that you compile, or `undefined` for the build in this platform's package.
 * @returns The constructor of the native layer.
 * @internal
 */
export async function loadNativePages(bindingPath: string | undefined): Promise<NativePagesConstructor> {
  const sqlite = await loadSirannonSqlite([OBJECT_STORAGE_FEATURE], bindingPath)
  const addon = createRequire(import.meta.url)(sqlite.bindingPath) as { StoredPages: NativePagesConstructor }
  return addon.StoredPages
}

/**
 * Returns the SQLite result code that a statement fails with when Sirannon cannot fetch its pages.
 *
 * @param error - The failure of the fetch.
 * @returns The result code for {@link NativePages.fail}.
 * @internal
 */
export function fetchFailureNumber(error: unknown): number {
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
    const { sqliteCode } = (err ?? {}) as { sqliteCode?: unknown }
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
