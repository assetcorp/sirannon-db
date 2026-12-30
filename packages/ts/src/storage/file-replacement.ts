import type { SQLiteConnection } from '../core/driver/types.js'
import type { StorageError } from '../core/storage/errors.js'
import type { GroupRoot } from '../core/storage/group.js'
import type { ResolvedStorage } from '../core/storage/options.js'
import type { StoredReplacement } from '../core/storage/replacement.js'
import { readCommitPosition } from './commit-source.js'
import { rootProof } from './format.js'
import type { HostedDatabase } from './hosted-driver.js'
import { writeLocalState } from './local-state.js'
import { NATIVE_OPEN, type NativePagesConstructor } from './native-pages.js'
import { PageIndex } from './page-index.js'
import { finishReplacement, removeSideFiles, replacementPath, sourcePath } from './replacement-files.js'
import { ReplacementState } from './replacement-state.js'
import { ReplacementUploads } from './replacement-uploads.js'
import type { PinnedRoot } from './root-pins.js'
import type { RootState } from './root-state.js'
import type { SharedStorage } from './shared-storage.js'
import { SideFile } from './side-file.js'
import type { StoreClient } from './store-client.js'
import { type CommitPosition, Uploader, type UploadSource } from './uploader.js'
import { ThreadSet } from './worker-threads.js'

const SIDE_FILE_CACHE_SHARE = 0.25

/**
 * What {@link FileReplacement} needs from the stored database that it replaces.
 *
 * @internal
 */
export interface FileReplacementParts extends Pick<HostedDatabase, 'base' | 'startHost' | 'path' | 'encryptionKey'> {
  Native: NativePagesConstructor
  client: StoreClient
  /** Identifies this open of the database in every piece that it stores. */
  writerId: string
  shared: SharedStorage
  /** The newest root of the database. */
  state: RootState
  options: ResolvedStorage
  /** The root that the source shows. */
  pinned: PinnedRoot
  /** Returns the key of the replacement. */
  targetKey: (() => Promise<Uint8Array>) | undefined
  authorize: () => Promise<void>
  /** Closes the files of the database, and calls the function once they are closed. */
  replaceClosedFiles: (replace: () => Promise<void>) => Promise<void>
  /** Moves the copies of the other files that are under the key of the database. */
  moveStoreCopy: () => Promise<void>
  /** Called once the replacement ends. */
  onEnded: () => void
}

/**
 * Builds a second stored file from one root of a database, and puts it in the place of the first.
 *
 * @internal
 */
export class FileReplacement implements StoredReplacement {
  private uploads: ReplacementUploads | null = null
  private uploader: Uploader | null = null
  private installed = false

  private constructor(
    private readonly parts: FileReplacementParts,
    private readonly state: ReplacementState,
    private source: SideFile | null,
    private readonly target: SideFile,
  ) {}

  /**
   * Opens the source and an empty replacement.
   *
   * @param parts - The database.
   * @returns The replacement.
   */
  static async start(parts: FileReplacementParts): Promise<FileReplacement> {
    const { path, client, shared, state, pinned, targetKey, options } = parts
    for (const side of [sourcePath(path), replacementPath(path)]) await removeSideFiles(side)
    const key = targetKey === undefined ? null : await targetKey()
    const proof = rootProof(key)
    key?.fill(0)
    const threads = new ThreadSet(1)
    const { pageSize, pages } = pinned.root
    const pinnedIndex = new PageIndex(client, shared.blocks, pinned.root)
    const side = { ...parts, threads, cacheBytes: () => options.cacheBytes * SIDE_FILE_CACHE_SHARE }
    const source = await SideFile.open({
      ...side,
      path: sourcePath(path),
      mode: pages === 0 ? NATIVE_OPEN.empty : NATIVE_OPEN.root,
      pageSize,
      pages,
      index: () => pinnedIndex,
    })
    const replacement = new ReplacementState(client, shared.blocks, state, proof)
    try {
      const target = await SideFile.open({
        ...side,
        path: replacementPath(path),
        encryptionKey: targetKey,
        mode: NATIVE_OPEN.empty,
        pageSize: 0,
        pages: 0,
        index: () => replacement.index,
      })
      return new FileReplacement(parts, replacement, source, target)
    } catch (err) {
      await source.close().catch(() => undefined)
      await removeSideFiles(source.path).catch(() => undefined)
      throw err
    }
  }

  get targetPath(): string {
    return this.target.path
  }

  get failure(): StorageError | null {
    return this.uploads?.failure ?? null
  }

  get isInstalled(): boolean {
    return this.installed
  }

  openSource(): Promise<SQLiteConnection> {
    const { source } = this
    if (source === null) throw new Error('The source of the replacement is closed')
    return source.driver.open(source.path, { walMode: false, walAutoCheckpoint: 0 })
  }

  async closeSource(): Promise<void> {
    const { source } = this
    if (source === null) return
    this.source = null
    await source.close()
    this.parts.pinned.release()
    await removeSideFiles(source.path)
  }

  openTarget(walMode = false): Promise<SQLiteConnection> {
    return this.target.driver.open(this.target.path, { walMode })
  }

  startUploads(): void {
    const { client, writerId, shared, options, authorize } = this.parts
    const { native, fetcher } = this.target
    const uploader = new Uploader(client, native, this.state, shared.blocks, fetcher, writerId)
    this.uploader = uploader
    this.uploads = new ReplacementUploads(this.target, uploader, shared, options, authorize)
  }

  async stopUploads(): Promise<void> {
    await this.uploads?.stop()
  }

  async uploadRest(target: SQLiteConnection): Promise<void> {
    await this.stopUploads()
    if (this.failure !== null) throw this.failure
    const position = await readCommitPosition(target)
    while (this.target.native.status().pending > 0) await this.upload(position)
  }

  async storeRoot(target: SQLiteConnection): Promise<GroupRoot> {
    const { state } = this
    state.writesRoots = true
    await this.upload(await readCommitPosition(target))
    if (state.position === null) throw new Error('The last upload of the replacement stores no root')
    return state.position
  }

  private async upload(position: CommitPosition): Promise<void> {
    const { target, parts } = this
    const uploader = this.uploader
    if (uploader === null) throw new Error('The uploads of the replacement are yet to start')
    const { pending, pageSize } = target.native.status()
    const source: UploadSource = {
      authorize: parts.authorize,
      fixCommit: async () => ({ ...position, release: async () => undefined }),
    }
    await parts.shared.withUploadMemory(pending * pageSize, () => uploader.upload(source, []))
    target.noteCache()
  }

  async install(): Promise<void> {
    const { path, replaceClosedFiles, moveStoreCopy } = this.parts
    await this.stopUploads()
    if (this.failure !== null) throw this.failure
    await this.target.close()
    await replaceClosedFiles(async () => {
      await writeLocalState(this.targetPath, this.state.localState())
      this.installed = true
      await finishReplacement(path, moveStoreCopy)
    })
  }

  async discard(): Promise<void> {
    try {
      this.interrupt()
      await this.stopUploads()
      await this.closeSource()
      await this.target.close()
      if (!this.installed) await removeSideFiles(this.targetPath)
    } finally {
      this.parts.pinned.release()
      this.parts.state.releaseReservedPieces()
      this.parts.onEnded()
    }
  }

  interrupt(): void {
    this.source?.abandon()
    this.target.abandon()
  }
}
