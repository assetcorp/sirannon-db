import { rename } from 'node:fs/promises'
import type { SQLiteConnection } from '../core/driver/types.js'
import { StorageError } from '../core/storage/errors.js'
import type { GroupCopy, GroupRoot } from '../core/storage/group.js'
import type { ResolvedStorage } from '../core/storage/options.js'
import type { HostedDatabase } from './hosted-driver.js'
import { type LocalState, writeLocalState } from './local-state.js'
import { NATIVE_OPEN, type NativePagesConstructor } from './native-pages.js'
import { activeState, type EntryRequest } from './open-stored.js'
import { PageIndex } from './page-index.js'
import { finishReplacement, removeSideFiles, replacementPath } from './replacement-files.js'
import { type FoundRoot, readRoot } from './root-discovery.js'
import type { SharedStorage } from './shared-storage.js'
import { SideFile } from './side-file.js'
import { ThreadSet } from './worker-threads.js'

const COPY_CACHE_SHARE = 0.25

/**
 * What {@link RootCopy} needs from the engine and the database that it replaces.
 *
 * @internal
 */
export interface RootCopyParts extends EntryRequest, Pick<HostedDatabase, 'base' | 'startHost' | 'encryptionKey'> {
  Native: NativePagesConstructor
  shared: SharedStorage
  options: ResolvedStorage
  /** Closes the stored files at the path if there are any, and calls the function once they are closed. */
  replaceClosedFiles: (replace: () => Promise<void>) => Promise<void>
  /** Moves the copies of the other files that are under the key of the database. */
  moveStoreCopy: () => Promise<void>
  /** Called once the copy ends. */
  onEnded: () => void
}

/**
 * A copy of a stored database that a replica opens from a root of the primary, next to the file that it replaces.
 *
 * @internal
 */
export class RootCopy implements GroupCopy {
  private installed = false

  private constructor(
    private readonly parts: RootCopyParts,
    private readonly found: FoundRoot,
    private readonly file: SideFile,
  ) {}

  /**
   * Opens a copy without a page on disk.
   *
   * @param parts - The database.
   * @param root - The position of the root.
   * @returns The copy.
   * @throws A `StorageError` with `STORAGE_CONFLICT` when the root describes an incomplete database.
   */
  static async open(parts: RootCopyParts, { piece, byteLength }: GroupRoot): Promise<RootCopy> {
    const { path, client, proof, shared, options } = parts
    const target = replacementPath(path)
    await removeSideFiles(target)
    const found = await readRoot(client, proof, { index: piece, byteLength })
    const { complete, replacement, pageSize, pages } = found.root
    if (!(complete || replacement) || pages === 0) {
      throw new StorageError(`Piece ${piece} of '${client.name}' describes an incomplete copy`, 'STORAGE_CONFLICT')
    }
    const index = new PageIndex(client, shared.blocks, found.root)
    const file = await SideFile.open({
      ...parts,
      path: target,
      mode: NATIVE_OPEN.root,
      pageSize,
      pages,
      threads: new ThreadSet(1),
      index: () => index,
      cacheBytes: () => options.cacheBytes * COPY_CACHE_SHARE,
    })
    return new RootCopy(parts, found, file)
  }

  get databaseBytes(): number {
    const { pageSize, pages } = this.found.root
    return pageSize * pages
  }

  open(): Promise<SQLiteConnection> {
    return this.file.driver.open(this.file.path, { walMode: false, walAutoCheckpoint: 0 })
  }

  async install(): Promise<void> {
    const { path, client, writerId, replaceClosedFiles, moveStoreCopy } = this.parts
    await this.file.close()
    await replaceClosedFiles(async () => {
      await writeLocalState(this.file.path, activeState(client.name, this.found, writerId))
      this.installed = true
      await finishReplacement(path, moveStoreCopy)
    })
  }

  async discard(): Promise<void> {
    try {
      this.interrupt()
      await this.file.close()
      if (!this.installed) await removeSideFiles(this.file.path)
    } finally {
      this.parts.onEnded()
    }
  }

  /** Fails the statements that wait for a page, because the copy or the process ends. */
  interrupt(): void {
    this.file.abandon()
  }
}

/**
 * Puts an ordinary database file in the place of a closed stored database. Every page of the file waits for an upload
 * or for a root that includes it.
 *
 * @param path - The path of the database file.
 * @param sourcePath - The path of the file that replaces it, in the same directory.
 * @param local - The recorded state of the stored database.
 * @param moveStoreCopy - Moves the copies of the other files that are under the key of the database.
 * @internal
 */
export async function replaceWithOrdinaryFile(
  path: string,
  sourcePath: string,
  local: LocalState,
  moveStoreCopy: () => Promise<void>,
): Promise<void> {
  const target = replacementPath(path)
  await removeSideFiles(target)
  await rename(sourcePath, target)
  await writeLocalState(target, { ...local, phase: 'entering' })
  await finishReplacement(path, moveStoreCopy)
}
