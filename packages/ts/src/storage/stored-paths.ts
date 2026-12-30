import { open, stat } from 'node:fs/promises'

const REPLACED_FLAG_OFFSET = 33

/**
 * Returns the path of the file that records which pages of a stored database are on disk.
 *
 * @param path - The path of the database file.
 * @returns The path of the page map.
 * @internal
 */
export function pageMapPath(path: string): string {
  return `${path}-pages`
}

/**
 * Marks the page map of a stored database, so that every process that reads the files opens the ones that take their
 * place. The caller closes the native layer of the files first, and then replaces or deletes them.
 *
 * @param path - The path of the database file.
 * @internal
 */
export async function retirePageMap(path: string): Promise<void> {
  if (((await sizeOf(pageMapPath(path))) ?? 0) <= REPLACED_FLAG_OFFSET) return
  const file = await open(pageMapPath(path), 'r+')
  try {
    await file.write(Uint8Array.of(1), 0, 1, REPLACED_FLAG_OFFSET)
  } finally {
    await file.close()
  }
}

/**
 * Returns the size of a file from its metadata, without a descriptor on a file that SQLite can hold open.
 *
 * @param path - The path of the file.
 * @returns The number of bytes, or `null` when the path holds no file.
 * @internal
 */
export async function sizeOf(path: string): Promise<number | null> {
  try {
    return (await stat(path)).size
  } catch (err) {
    if ((err as { code?: unknown }).code === 'ENOENT') return null
    throw err
  }
}

/**
 * Returns whether a path holds a file with at least one byte.
 *
 * @param path - The path of the file.
 * @returns `true` for such a file.
 * @internal
 */
export async function holdsBytes(path: string): Promise<boolean> {
  return ((await sizeOf(path)) ?? 0) > 0
}
