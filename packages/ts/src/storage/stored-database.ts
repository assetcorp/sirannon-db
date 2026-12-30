import type { DatabaseSnapshot } from '../core/backup/database-snapshot.js'
import type { KeptLog } from '../core/backup/kept-log.js'
import type { SQLiteDriver } from '../core/driver/types.js'
import type { StorageHost, StoredDatabase } from '../core/storage/engine.js'
import { StorageError } from '../core/storage/errors.js'
import type { StorageMember, UploadPlan } from '../core/storage/group.js'
import { type ResolvedStorage, resolveStorageOptions } from '../core/storage/options.js'
import type { ReplacementRequest, StoredReplacement } from '../core/storage/replacement.js'
import type { StorageHold, StorageOptions, StorageStatus } from '../core/storage/types.js'
import { CacheTrimmer } from './cache-limits.js'
import { DatabaseUploads } from './database-uploads.js'
import { FailureLog, unconfirmedWrite } from './failure-log.js'
import { FileReplacement } from './file-replacement.js'
import { removeLocalState } from './local-state.js'
import type { NativePages, NativePagesStatus } from './native-pages.js'
import { phaseFrom } from './open-stored.js'
import { PageFetcher, writerBasis } from './page-fetcher.js'
import { fetchAbsentPages } from './page-return.js'
import { removeStoredFiles } from './replacement-files.js'
import { replaceWithOrdinaryFile } from './root-copy.js'
import { RootSnapshots } from './root-snapshots.js'
import type { RootState } from './root-state.js'
import { StoredCache } from './stored-cache.js'
import type { StoredFileParts, StoredFileUse } from './stored-file-parts.js'
import { holdsBytes } from './stored-paths.js'
import { isSuperseded } from './superseded.js'

const MOST_PREFETCHED_BYTES = 8 * 1024 * 1024
const PREFETCHED_CACHE_SHARE = 0.25
const PAGES_ALWAYS_ON_DISK = 2
const CACHE_SHARE_DURING_REPLACEMENT = 0.5
const SHORTEST_ROOT_WAIT_MS = 60_000
const ROOT_WAIT_INTERVALS = 2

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
  private readonly cache: StoredCache
  private readonly uploads: DatabaseUploads
  private readonly snapshots: RootSnapshots
  private options: ResolvedStorage
  private hosted: SQLiteDriver | null = null
  private use: StoredFileUse | null = null
  private replacement: FileReplacement | null = null
  private readonly failures = new FailureLog()
  private releasing: Promise<void> | null = null
  private startsEmpty: boolean
  private discards = false
  private lastCounts: NativePagesStatus | null = null

  constructor(private readonly parts: StoredFileParts) {
    const { native, state, client, writerId, shared, options } = parts
    this.native = native
    this.state = state
    this.options = options
    this.startsEmpty = native.status().stored <= PAGES_ALWAYS_ON_DISK
    this.fetcher = new PageFetcher(
      client,
      native,
      () => writerBasis(state.index),
      failure => this.noteFetch(failure),
    )
    this.trimmer = new CacheTrimmer(
      native,
      () => state.index,
      page => this.fetcher.isFetching(page),
    )
    this.cache = new StoredCache({
      owner: this,
      native,
      trimmer: this.trimmer,
      shared,
      maxBytes: this.mostCachedBytes,
      keepsEveryPage: this.keepsEveryPage,
    })
    this.uploads = new DatabaseUploads({
      ...{ client, writerId, native, state, shared },
      fetcher: this.fetcher,
      options: () => this.options,
      onSettled: failure => this.noteUpload(failure),
    })
    this.snapshots = new RootSnapshots(client, shared.blocks, this.uploads)
  }

  /** Starts a fetch for every page that a statement waits for. */
  readonly serveRequests = (): void => {
    if (this.releasing === null) this.fetcher.serveRequests()
  }

  /** Returns the last failure of a fetch, or `null` when the last fetch succeeds. */
  readonly lastFetchFailure = (): unknown => this.failures.lastFetch

  readonly countRemovals = (): number => this.trimmer.removals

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
    const { client, path } = this.parts
    if (use.options.name !== client.name) {
      throw new StorageError(
        `The database at ${path} is stored under '${client.name}', so it cannot open under '${use.options.name}'`,
        'STORAGE_CONFLICT',
      )
    }
    this.uploads.prepareReopen(use.waitsForGroup)
    this.apply(use.options)
    this.use = use
    this.hosted = driver
    this.fetchPathsToRows()
  }

  private apply(options: ResolvedStorage): void {
    this.parts.client.use(options.store, options.requestTimeoutMs)
    if (options.store !== this.options.store) this.state.noteStopped()
    this.options = options
  }

  readonly renewEpoch = (renew: () => Promise<void>): Promise<void> => this.state.renewEpoch(renew)

  attach(host: StorageHost): void {
    this.uploads.attach(host)
    this.cache.note()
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

  async confirmWrite(onPrimary = false): Promise<void> {
    if (this.options.confirmWrites === 'disk' || (this.uploads.isReplica && !onPrimary)) return
    try {
      await this.uploads.run()
    } catch (err) {
      throw unconfirmedWrite(err)
    }
  }

  get member(): StorageMember {
    return this.uploads
  }

  get keptLog(): KeptLog {
    return this.uploads.keptLog
  }

  openSnapshot(): Promise<DatabaseSnapshot> {
    const { uploadIntervalMs } = this.options
    return this.snapshots.open(Math.max(SHORTEST_ROOT_WAIT_MS, uploadIntervalMs * ROOT_WAIT_INTERVALS))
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
        authorize: () => this.uploads.authorize(),
        replaceClosedFiles: replace => parts.inTurn(() => this.replaceClosedFiles(replace)),
        onEnded: () => {
          this.replacement = null
          this.cache.note()
        },
      })
      this.replacement = replacement
      this.cache.note()
      return replacement
    } catch (err) {
      pinned.release()
      throw err
    }
  }

  /**
   * Closes the files, and calls a function that replaces them. The caller closes every connection first.
   *
   * @param replace - Replaces the files.
   */
  async replaceClosedFiles(replace: () => Promise<void>): Promise<void> {
    this.hosted = null
    this.releasing ??= this.closeFiles(async () => undefined)
    await this.releasing
    await replace()
  }

  replaceFile(sourcePath: string): Promise<void> {
    const { parts, state, use } = this
    if (use === null) throw this.closedError()
    return parts.inTurn(() =>
      this.replaceClosedFiles(() => replaceWithOrdinaryFile(parts.path, sourcePath, state.recorded, use.moveStoreCopy)),
    )
  }

  status(): StorageStatus {
    const { root, rootPiece, phase } = this.state
    const { pageSize, cached, pending, logFrames, logFramesCopied } = this.lastCounts ?? this.native.status()
    return {
      state: phase,
      uploadedPiece: root.complete ? rootPiece : null,
      pendingBytes: (pending + Math.max(0, logFrames - logFramesCopied)) * pageSize,
      cachedBytes: cached * pageSize,
      ...(this.failures.latest ? { lastError: { ...this.failures.latest } } : {}),
    }
  }

  change(options: StorageOptions): void {
    const next = resolveStorageOptions(this.parts.id, options)
    if (next.store !== this.options.store || next.name !== this.options.name) {
      throw new StorageError(
        'An open database keeps its store and its name, so give the same storage.store and storage.name with the new limits',
        'STORAGE_CONFLICT',
      )
    }
    this.apply(next)
    this.uploads.reschedule()
    this.cache.note()
  }

  clearCache(): Promise<number> {
    return this.cache.trimTo(0)
  }

  /**
   * Removes the least recently used pages of the database from disk.
   *
   * @param bytes - The number of bytes to free.
   * @returns The number of bytes that the removal frees.
   */
  shrinkBy(bytes: number): Promise<number> {
    return this.cache.shrinkBy(bytes)
  }

  private readonly keepsEveryPage = (): boolean => this.state.phase === 'leaving'

  private readonly mostCachedBytes = (): number =>
    this.options.cacheBytes * (this.replacement === null ? 1 : CACHE_SHARE_DURING_REPLACEMENT)

  private noteFetch(failure: unknown): void {
    this.failures.noteFetch(failure)
    if (failure === null) this.cache.note()
  }

  private noteUpload(failure: unknown): void {
    this.failures.noteUpload(failure)
    if (failure === null) this.cache.note()
    if (!this.isOpen && !this.uploads.hasWork) void this.release()
  }

  async fetchEveryPage(cancelled: () => boolean): Promise<void> {
    await this.state.record({ phase: 'leaving' })
    await this.trimmer.settled()
    this.cache.count()
    await fetchAbsentPages(this.native, this.fetcher, cancelled)
  }

  async cancelLeaving(): Promise<void> {
    if (this.releasing !== null || !this.keepsEveryPage()) return
    await this.state.record({ phase: phaseFrom(this.state.root) })
    this.cache.note()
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
    this.snapshots.end()
    return this.uploads.finish(skipsLastUpload)
  }

  async close(): Promise<UploadPlan | null> {
    if (this.hosted === null) return null
    this.hosted = null
    const plan = this.discards ? null : this.uploads.uploadPlan
    const hasLog = await holdsBytes(`${this.parts.path}-wal`).catch(() => true)
    if (!this.discards && this.uploads.continueClosed(hasLog)) return null
    await this.release()
    return plan
  }

  isSuperseded(): Promise<boolean> {
    return isSuperseded(this.parts.client, this.state.proof, this.state)
  }

  discardOnClose(): void {
    this.discards = true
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

  /** Closes the files, and leaves the pages that wait for an upload on disk. */
  release(): Promise<void> {
    this.releasing ??= this.closeFiles()
    return this.releasing
  }

  private async closeFiles(convert?: () => Promise<void>): Promise<void> {
    const { shared, onReleased } = this.parts
    let bytesOnDisk = 0
    this.cache.end()
    try {
      await this.uploads.stop()
      await this.fetcher.settled()
      await this.trimmer.stop()
      this.lastCounts = this.native.status()
      bytesOnDisk = this.lastCounts.cached * this.lastCounts.pageSize
      try {
        await convert?.()
      } finally {
        await this.native.close()
      }
      if (this.discards) await removeStoredFiles(this.parts.path)
      if (convert || this.discards) bytesOnDisk = 0
    } finally {
      shared.cachedBytes.set(this, 0)
      onReleased(bytesOnDisk)
    }
  }
}
