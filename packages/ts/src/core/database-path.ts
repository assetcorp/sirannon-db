/**
 * The path that opens a private database in memory.
 *
 * @internal
 */
export const IN_MEMORY_PATH = ':memory:'

const URI_PATH_PREFIX = 'file:'

/**
 * Returns whether a path is an ordinary path to a file.
 *
 * @param path - The path from the caller.
 * @returns `false` for a database in memory, for a URI, and for an empty path, which SQLite opens as a temporary file.
 * @internal
 */
export function isPlainFilePath(path: string): boolean {
  return path !== '' && path !== IN_MEMORY_PATH && !path.startsWith(URI_PATH_PREFIX)
}
