import { rename, rm, stat } from 'node:fs/promises'
import { removeStoredFiles } from '../../storage/replacement-files.js'
import { assembleStoredFile } from './assemble.js'
import type { BackupChainBase } from './chain.js'
import { checkpointLog } from './checkpoint.js'
import type { BackupDestination } from './destination.js'
import type { RebuiltDatabaseOpener } from './restore-apply.js'
import { rebuiltDatabaseOpener } from './restore-keyed.js'
import type { BackupRestoreOptions } from './restore-options.js'

const BUILD_SUFFIX = '.restoring'

/**
 * The database that a restore builds, before it takes the path from the caller.
 *
 * @internal
 */
export interface RebuildTarget {
  /** The path at which the restore builds the database. */
  readonly path: string
  /** Opens that database under its key. */
  readonly openRebuilt: RebuiltDatabaseOpener
  /**
   * Takes the full copy at the start of the chain.
   *
   * @param destination - The destination that holds the pieces of the copy.
   * @param base - The record of the copy.
   * @param onPiece - Called after each piece with the running counts.
   */
  takeFullCopy(
    destination: BackupDestination,
    base: BackupChainBase,
    onPiece: (piecesRead: number, bytesRead: number) => void,
  ): Promise<void>
  /** Puts the finished database at the path from the caller. */
  install(): Promise<void>
  /**
   * Deletes an unfinished database.
   *
   * @param failure - The error that stops the restore.
   * @returns The error for the caller.
   */
  discard(failure: unknown): Promise<unknown>
  /** Releases what the restore holds open, after a success or a failure. */
  close(): Promise<void>
}

async function removeLogBeside(path: string): Promise<void> {
  await rm(`${path}-wal`, { force: true }).catch(() => {})
  await rm(`${path}-shm`, { force: true }).catch(() => {})
}

async function removeDatabaseAndLog(path: string): Promise<void> {
  await rm(path, { force: true }).catch(() => {})
  await removeLogBeside(path)
}

async function foldLogIntoDatabase(openRebuilt: RebuiltDatabaseOpener, path: string): Promise<boolean> {
  const existing = await stat(path).catch(() => undefined)
  if (!existing) return true
  const log = await stat(`${path}-wal`).catch(() => undefined)
  if (!log || log.size === 0) return true
  const conn = await openRebuilt(path).catch(() => undefined)
  if (!conn) return false
  const folded = await checkpointLog(conn).catch(() => undefined)
  await conn.close().catch(() => undefined)
  return folded?.emptied === true
}

/**
 * Builds a database as a local file next to the path from the caller, and renames it onto that path.
 *
 * @param options - The driver, the path, and the key.
 * @returns The target.
 * @internal
 */
export async function localRebuildTarget(
  options: Pick<BackupRestoreOptions, 'driver' | 'destPath' | 'encryption'>,
): Promise<RebuildTarget> {
  const { destPath } = options
  const path = `${destPath}${BUILD_SUFFIX}`
  const openRebuilt = rebuiltDatabaseOpener(options.driver, options.encryption)
  await removeDatabaseAndLog(path)
  return {
    path,
    openRebuilt,
    async takeFullCopy(destination, base, onPiece) {
      await assembleStoredFile(destination, base, path, onPiece)
    },
    async install() {
      if (!(await removeStoredFiles(destPath))) {
        const logFoldedIn = await foldLogIntoDatabase(openRebuilt, destPath)
        if (logFoldedIn) await removeLogBeside(destPath)
        else await removeDatabaseAndLog(destPath)
      }
      await rename(path, destPath)
    },
    async discard(failure) {
      await removeDatabaseAndLog(path)
      return failure
    },
    close: async () => undefined,
  }
}
