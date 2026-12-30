import { isPlainFilePath } from '../database-path.js'
import type { DatabaseFileSystem } from '../driver/file-system.js'
import type { SQLiteDriver } from '../driver/types.js'
import { EncryptionError } from '../encryption/errors.js'
import { StorageError } from './errors.js'

const PAGE_MAP_SUFFIX = '-pages'
const REPLACEMENT_STATE_SUFFIX = '.sirannon-replacement-root'

/**
 * The database file that {@link assertStorableFile} and {@link assertWholeFile} check.
 *
 * @internal
 */
export interface CheckedFile {
  id: string
  path: string
  driver: SQLiteDriver
  /** Whether the database uses the write-ahead log. */
  walMode: boolean
}

/**
 * Checks that a database can be in object storage mode, which needs an ordinary file path and the write-ahead log.
 *
 * @param file - The database file.
 * @throws A `StorageError` with `STORAGE_UNSUPPORTED` for a path that is not an ordinary file path, and with
 * `INVALID_STORAGE` for a database without the write-ahead log.
 */
export function assertStorableFile({ id, path, walMode }: CheckedFile): void {
  if (!isPlainFilePath(path)) {
    throw new StorageError(
      `Database '${id}' needs an ordinary file path for object storage mode`,
      'STORAGE_UNSUPPORTED',
    )
  }
  if (!walMode) {
    throw new StorageError(
      `Database '${id}' has walMode set to false, and object storage mode needs the write-ahead log`,
      'INVALID_STORAGE',
    )
  }
}

async function findsFile(files: DatabaseFileSystem, path: string): Promise<boolean> {
  try {
    return await files.exists(path)
  } catch (err) {
    if (err instanceof EncryptionError && err.code === 'ENCRYPTION_UNSUPPORTED') return false
    throw err
  }
}

/**
 * Checks that the file of a database without the storage option holds every page, and that no unfinished restore into
 * an object store is waiting to replace it.
 *
 * @param file - The database file.
 * @throws A `StorageError` with `STORAGE_REQUIRED` when the object store holds pages that the file lacks, and when such
 * a restore is next to the file.
 */
export async function assertWholeFile({ id, path, driver }: CheckedFile): Promise<void> {
  const { files } = driver
  if (files === undefined || !isPlainFilePath(path)) return
  if (await findsFile(files, `${path}${PAGE_MAP_SUFFIX}`)) {
    throw new StorageError(
      `The file of database '${id}' lacks pages that the object store holds, so open it with the storage option`,
      'STORAGE_REQUIRED',
    )
  }
  if (await findsFile(files, `${path}${REPLACEMENT_STATE_SUFFIX}`)) {
    throw new StorageError(
      `A restore of database '${id}' into the object store is unfinished, so open it with the storage option to finish it`,
      'STORAGE_REQUIRED',
    )
  }
}
