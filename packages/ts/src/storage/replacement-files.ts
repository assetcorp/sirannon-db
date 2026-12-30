import { rename, rm } from 'node:fs/promises'
import { localStatePath, syncDirectory } from './local-state.js'
import { pageMapPath, retirePageMap, sizeOf } from './stored-paths.js'

const REPLACEMENT_SUFFIX = '.sirannon-replacement'
const SOURCE_SUFFIX = '.sirannon-source'
const LOG_SUFFIXES = ['-journal', '-wal', '-shm'] as const

/**
 * Returns the path of the file that replaces a stored database once a key change or a compaction ends.
 *
 * @param path - The path of the database file.
 * @returns The path of the replacement.
 * @internal
 */
export function replacementPath(path: string): string {
  return `${path}${REPLACEMENT_SUFFIX}`
}

/**
 * Returns the path of the file through which a key change or a compaction reads one root of a stored database.
 *
 * @param path - The path of the database file.
 * @returns The path of the source.
 * @internal
 */
export function sourcePath(path: string): string {
  return `${path}${SOURCE_SUFFIX}`
}

/**
 * Returns whether a file is the replacement or the source of another database.
 *
 * @param path - The path of the file.
 * @returns `true` for such a file.
 * @internal
 */
export function belongsToReplacement(path: string): boolean {
  return path.endsWith(REPLACEMENT_SUFFIX) || path.endsWith(SOURCE_SUFFIX)
}

/**
 * Deletes a source or a replacement with its page map and its journal files. The page map goes last, so that a later
 * open finds the rest of the files after a crash.
 *
 * @param path - The path of the source or the replacement.
 * @internal
 */
export async function removeSideFiles(path: string): Promise<void> {
  for (const suffix of ['', ...LOG_SUFFIXES]) await rm(`${path}${suffix}`, { force: true })
  await rm(`${localStatePath(path)}-new`, { force: true })
  await rm(pageMapPath(path), { force: true })
}

/**
 * Deletes the state file of a replacement, so that a later open uses the database that the replacement stands next to.
 *
 * @param replacement - The path of the replacement.
 * @internal
 */
export async function withdrawReplacement(replacement: string): Promise<void> {
  if ((await sizeOf(localStatePath(replacement))) === null) return
  await rm(localStatePath(replacement), { force: true })
  await syncDirectory(replacement)
}

/**
 * Deletes what a stopped key change or compaction leaves next to a database.
 *
 * @param path - The path of the database file.
 * @internal
 */
export async function discardReplacement(path: string): Promise<void> {
  for (const side of [sourcePath(path), replacementPath(path)]) {
    const exists = (await sizeOf(pageMapPath(side))) !== null || (await sizeOf(side)) !== null
    if (exists) await removeSideFiles(side)
  }
}

/**
 * Deletes every local file of a stored database, so that an ordinary database file can take its path.
 *
 * @param path - The path of the database file.
 * @returns `true` when the path holds a stored database, and `false` when the call finds none and changes nothing.
 * @internal
 */
export async function removeStoredFiles(path: string): Promise<boolean> {
  if ((await sizeOf(pageMapPath(path))) === null && !(await hasReplacement(path))) return false
  await retirePageMap(path)
  await rm(localStatePath(replacementPath(path)), { force: true })
  await discardReplacement(path)
  for (const suffix of LOG_SUFFIXES) await rm(`${path}${suffix}`, { force: true })
  for (const file of [path, localStatePath(path)]) await rm(file, { force: true })
  await removeSideFiles(path)
  await syncDirectory(path)
  return true
}

/**
 * Returns whether a replacement is complete, so that it takes the place of the database file.
 *
 * @param path - The path of the database file.
 * @returns `true` while the state file of the replacement exists.
 * @internal
 */
export async function hasReplacement(path: string): Promise<boolean> {
  return (await sizeOf(localStatePath(replacementPath(path)))) !== null
}

async function renameWhenPresent(from: string, to: string): Promise<void> {
  if ((await sizeOf(from)) !== null) await rename(from, to)
}

/**
 * Moves a complete replacement into the place of the database file. A later call can finish the move after a crash at
 * any step, because the database file moves first and the state file moves last. A replacement without a page map is an
 * ordinary database file, so the call deletes the page map of the file that it replaces.
 *
 * @param path - The path of the database file.
 * @param moveStoreCopy - Moves the copies of the other files that are under the key of the database.
 * @internal
 */
export async function finishReplacement(path: string, moveStoreCopy: () => Promise<void>): Promise<void> {
  if (!(await hasReplacement(path))) return
  const replacement = replacementPath(path)
  await retirePageMap(path)
  for (const suffix of LOG_SUFFIXES) await rm(`${path}${suffix}`, { force: true })
  if ((await sizeOf(replacement)) !== null) {
    if ((await sizeOf(pageMapPath(replacement))) === null) await rm(pageMapPath(path), { force: true })
    await syncDirectory(path)
    await rename(replacement, path)
    await syncDirectory(path)
  }
  await renameWhenPresent(pageMapPath(replacement), pageMapPath(path))
  await moveStoreCopy()
  await syncDirectory(path)
  await rename(localStatePath(replacement), localStatePath(path))
  await syncDirectory(path)
}
