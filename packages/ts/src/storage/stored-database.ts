import type { SQLiteDriver } from '../core/driver/types.js'
import type { StorageHost, StoredDatabase } from '../core/storage/engine.js'
import { StorageError } from '../core/storage/errors.js'
import { type ResolvedStorage, resolveStorageOptions } from '../core/storage/options.js'
import type { ReplacementRequest, StoredReplacement } from '../core/storage/replacement.js'
import type { StorageHold, StorageOptions, StorageStatus } from '../core/storage/types.js'
import { CacheTrimmer } from './cache-limits.js'
import { DatabaseUploads } from './database-uploads.js'
import { FailureLog, unconfirmedWrite } from './failure-log.js'
import { FileReplacement, type FileReplacementParts } from './file-replacement.js'
import { removeLocalState } from './local-state.js'
import type { NativePages, NativePagesConstructor } from './native-pages.js'
import type { StoredFiles } from './open-stored.js'
import { PageFetcher } from './page-fetcher.js'
import { fetchAbsentPages } from './page-return.js'
import type { RootState } from './root-state.js'
import type { SharedStorage } from './shared-storage.js'
import type { StoreClient } from './store-client.js'
import { holdsBytes } from './stored-paths.js'

const MOST_PREFETCHED_BYTES = 8 * 1024 * 1024
const PREFETCHED_CACHE_SHARE = 0.25
const PAGES_ALWAYS_ON_DISK = 2
const CACHE_SHARE_DURING_REPLACEMENT = 0.5

/**
 * What {@link StoredFile} needs from the engine that opens it.
 *
 * @internal
 */
export interface StoredFileParts extends StoredFiles {
  id: string
  path: string
  client: StoreClient
  shared: SharedStorage
  options: ResolvedStorage
  Native: NativePagesConstructor
  /** Performs an operation while no other caller opens the database or clears its cache. */
  inTurn: (operation: () => Promise<void>) => Promise<void>
  /** Called once the files are closed, with the bytes of the database that stay on disk. */
  onReleased: (bytesOnDisk: number) => void
}

/**
 * What one open of a database gives to {@link StoredFile}.
 *
 * @internal
 */
export interface StoredFileUse extends Pick<FileReplacementParts, 'base' | 'startHost' | 'encryptionKey'> {
  options: ResolvedStorage
  /** Moves the copies of the other files that are under the key of a replacement. */
  moveStoreCopy: () => Promise<void>
}

/**
 * One database whose pages are in an object store, from its first open until the store holds every write after a close.
 *
 * @internal
 */
export class StoredFile implements StoredDatabase {
  private readonly native: NativePages
  private readonly state: RootState
  private readonly fetcher: PageFetcher
  private readonly trimmer: CacheTrimmer
  private readonly uploads: DatabaseUploads
  private options: ResolvedStorage
  private hosted: SQLiteDriver | null = null
  private use: StoredFileUse | null = null
  private replacement: FileReplacement | null = null
  private readonly failures = new FailureLog()
  private releasing: Promise<void> | null = null
  private startsEmpty: boolean

  constructor(private readonly parts: StoredFileParts) {
    const { native, state, client, shared, options } = parts
    this.native = native
    this.state = state
    this.options = options
    this.startsEmpty = native.status().stored <= PAGES_ALWAYS_ON_DISK
    this.fetcher = new PageFetcher(
      client,
      native,
      () => state.index,
      failure => this.noteFetch(failure),
    )
    this.trimmer = new CacheTrimmer(
      native,
      () => state.index,
      page => this.fetcher.isFetching(page),
    )
    this.uploads = new DatabaseUploads({
      client,
      native,
      state,
      shared,
      fetcher: this.fetcher,
      options: () => this.options,
      onSettled: failure => this.noteUpload(failure),
    })
  }

  /** Starts a fetch for every page that a statement waits for. */
  readonly serveRequests = (): void => {
    if (this.releasing === null) this.fetcher.serveRequests()
  }

  /** Returns the last failure of a fetch, or `null` when the last fetch succeeds. */
  readonly lastFetchFailure = (): string | null => this.failures.lastFetch

  /** Whether connections use the database. */
  get isOpen(): boolean {
    return this.hosted !== null
  }

  get path(): string {
    return this.parts.path
  }

  get driver(): SQLiteDriver {
    if (this.hosted === null) throw this.closedError()
    return this.hosted
  }

  private closedError(): StorageError {
    return new StorageError(`The database at ${this.parts.path} is closed`, 'STORAGE_CONFLICT')
  }

  /** The end of the files, or `null` while they are open. */
  get released(): Promise<void> | null {
    return this.releasing
  }

  /**
   * Takes the connections of a new open, or of the first one.
   *
   * @param driver - The driver that opens the connections.
   * @param use - The options and the key of the open.
   */
  open(driver: SQLiteDriver, use: StoredFileUse): void {
    const { client } = this.parts
    const { options } = use
    if (options.name !== client.name) {
      throw new StorageError(
        `The database at ${this.parts.path} is stored under '${client.name}', so it cannot open under '${options.name}'`,
        'STORAGE_CONFLICT',
      )
    }
    this.uploads.prepareReopen()
    this.apply(options)
    this.use = use
    this.hosted = driver
    this.fetchPathsToRows()
  }

  private apply(options: ResolvedStorage): void {
    this.parts.client.use(options.store, options.requestTimeoutMs)
    if (options.store !== this.options.store) this.state.noteStopped()
    this.options = options
  }

  attach(host: StorageHost): void {
    this.uploads.attach(host)
    this.noteCache()
  }

  private fetchPathsToRows(): void {
    if (!this.startsEmpty) return
    this.startsEmpty = false
    const share = Math.floor(this.options.cacheBytes * PREFETCHED_CACHE_SHARE)
    this.fetcher.fetchInteriorPages(Math.min(share, MOST_PREFETCHED_BYTES)).catch(() => undefined)
  }

  admitWrite(): void {
    this.uploads.admitWrite()
  }

  async confirmWrite(): Promise<void> {
    if (this.options.confirmWrites === 'disk') return
    try {
      await this.uploads.run()
    } catch (err) {
      throw unconfirmedWrite(err)
    }
  }

  checkpointsFree(): Promise<void> {
    return this.uploads.checkpointsFree()
  }

  upload(): Promise<void> {
    return this.uploads.run()
  }

  hold(expiresAt: number): Promise<StorageHold> {
    return this.uploads.hold(expiresAt)
  }

  releaseHold(holdId: string): Promise<void> {
    return this.uploads.release(holdId)
  }

  async startReplacement({ encryptionKey, atCommit }: ReplacementRequest): Promise<StoredReplacement> {
    const { use, parts, options, state } = this
    if (use === null) throw this.closedError()
    const pinned = await this.uploads.pin(atCommit)
    try {
      const replacement = await FileReplacement.start({
        ...parts,
        ...use,
        options,
        state,
        pinned,
        targetKey: encryptionKey,
        authorize: this.uploads.authorize,
        replaceClosedFiles: replace => parts.inTurn(() => this.replaceFiles(replace)),
        onEnded: () => {
          this.replacement = null
          this.noteCache()
        },
      })
      this.replacement = replacement
      this.noteCache()
      return replacement
    } catch (err) {
      pinned.release()
      throw err
    }
  }

  private async replaceFiles(replace: () => Promise<void>): Promise<void> {
    this.hosted = null
    this.releasing ??= this.closeFiles(async () => undefined)
    await this.releasing
    await replace()
  }

  status(): StorageStatus {
    const { root, rootPiece, phase } = this.state
    const { pageSize, stored, pending, logFrames, logFramesCopied } = this.native.status()
    const { latest } = this.failures
    return {
      state: phase,
      uploadedPiece: root.complete ? rootPiece : null,
      pendingBytes: (pending + Math.max(0, logFrames - logFramesCopied)) * pageSize,
      cachedBytes: stored * pageSize,
      ...(latest ? { lastError: { ...latest } } : {}),
    }
  }

  change(options: StorageOptions): void {
    const next = resolveStorageOptions(this.parts.id, options)
    if (next.store !== this.options.store || next.name !== this.options.name) {
      throw new StorageError(
        'An open database keeps its store and its name, so give the same storage.store and storage.name with the new limits',
        'INVALID_STORAGE',
      )
    }
    this.apply(next)
    this.uploads.reschedule()
    this.noteCache()
  }

  clearCache(): Promise<number> {
    return this.trimTo(0)
  }

  /**
   * Removes the least recently used pages of the database from disk.
   *
   * @param bytes - The number of bytes to free.
   * @returns The number of bytes that the removal frees.
   */
  async shrinkBy(bytes: number): Promise<number> {
    return this.releasing === null ? this.trimTo(Math.max(0, this.countCache() - bytes)) : 0
  }

  private get keepsEveryPage(): boolean {
    return this.state.phase === 'leaving'
  }

  private async trimTo(bytes: number): Promise<number> {
    if (this.releasing !== null || this.keepsEveryPage) return 0
    const freed = await this.trimmer.trim(bytes)
    if (this.releasing === null) this.countCache()
    return freed
  }

  private noteFetch(failure: unknown): void {
    this.failures.noteFetch(failure)
    if (failure === null) this.noteCache()
  }

  private noteUpload(failure: unknown): void {
    this.failures.noteUpload(failure)
    if (failure === null) this.noteCache()
    if (!this.isOpen && !this.uploads.hasWork) void this.release()
  }

  private countCache(): number {
    const { stored, pageSize } = this.native.status()
    const bytes = this.keepsEveryPage ? 0 : stored * pageSize
    this.parts.shared.cachedBytes.set(this, bytes)
    return bytes
  }

  private noteCache(): void {
    if (this.releasing !== null) return
    const share = this.replacement === null ? 1 : CACHE_SHARE_DURING_REPLACEMENT
    const cacheBytes = this.options.cacheBytes * share
    if (this.countCache() > cacheBytes) {
      this.trimmer.trim(cacheBytes).then(
        () => {
          if (this.releasing === null) this.countCache()
        },
        () => undefined,
      )
    }
    this.parts.shared.onCacheGrowth()
  }

  async fetchEveryPage(cancelled: () => boolean): Promise<void> {
    await this.state.record({ phase: 'leaving' })
    await this.trimmer.settled()
    this.countCache()
    await fetchAbsentPages(this.native, this.fetcher, cancelled)
  }

  async cancelLeaving(): Promise<void> {
    if (this.releasing !== null || !this.keepsEveryPage) return
    await this.state.record({ phase: this.state.root.complete ? 'active' : 'entering' })
    this.noteCache()
  }

  async restoreFile(): Promise<void> {
    this.hosted = null
    this.releasing ??= this.closeFiles(() => this.native.restoreLocalFile())
    try {
      await this.releasing
    } catch (err) {
      if (this.parts.Native.isStored(this.parts.path)) throw err
    }
    await removeLocalState(this.parts.path).catch(() => undefined)
  }

  finish(skipsLastUpload?: boolean): Promise<void> {
    return this.uploads.finish(skipsLastUpload)
  }

  async close(): Promise<void> {
    if (this.hosted === null) return
    this.hosted = null
    const holdsLog = await holdsBytes(`${this.parts.path}-wal`).catch(() => true)
    if (!holdsLog && this.uploads.continueClosed()) return
    await this.release()
  }

  /** Uploads what waits in a closed database when the store answers, and closes its files. */
  async end(): Promise<void> {
    if (this.releasing === null) {
      const { store, requestTimeoutMs } = this.options
      const canUpload = this.uploads.hasWork && !this.parts.shared.failsRecently(store, requestTimeoutMs)
      if (canUpload) await this.uploads.run().catch(() => undefined)
    }
    await this.release()
  }

  /** Fails every statement that waits for a page, because the process ends. */
  abandon(): void {
    this.replacement?.interrupt()
    if (this.releasing === null) this.native.abandon()
  }

  private release(): Promise<void> {
    this.releasing ??= this.closeFiles()
    return this.releasing
  }

  private async closeFiles(convert?: () => Promise<void>): Promise<void> {
    const { shared, onReleased } = this.parts
    let bytesOnDisk = 0
    try {
      await this.uploads.stop()
      await this.fetcher.settled()
      await this.trimmer.stop()
      const { stored, pageSize } = this.native.status()
      bytesOnDisk = stored * pageSize
      try {
        await convert?.()
      } finally {
        await this.native.close()
      }
      if (convert) bytesOnDisk = 0
    } finally {
      shared.cachedBytes.set(this, 0)
      onReleased(bytesOnDisk)
    }
  }
}
