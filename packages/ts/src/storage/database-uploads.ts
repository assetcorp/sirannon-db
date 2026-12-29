import { randomBytes } from 'node:crypto'
import type { StorageHost } from '../core/storage/engine.js'
import { StorageError } from '../core/storage/errors.js'
import type { ResolvedStorage } from '../core/storage/options.js'
import type { StorageHold } from '../core/storage/types.js'
import {
  CheckpointHold,
  type CommitPosition,
  CommitSource,
  CommitUnavailable,
  pauseBeforeRetry,
  readCommitPosition,
} from './commit-source.js'
import type { PieceHold } from './format.js'
import type { NativePages } from './native-pages.js'
import type { PageFetcher } from './page-fetcher.js'
import { PieceCollector } from './piece-collector.js'
import type { RootState } from './root-state.js'
import type { SharedStorage } from './shared-storage.js'
import type { StoreClient } from './store-client.js'
import { UploadSchedule } from './upload-schedule.js'
import { type FixedCommit, Uploader } from './uploader.js'

const LEAST_UPLOAD_MEMORY_BYTES = 1024 * 1024
const MOST_UPLOAD_MEMORY_BYTES = 48 * 1024 * 1024
const LONGEST_COMMIT_WAIT_MS = 30_000
const LONGEST_RETRY_DELAY_MS = 60_000
const CLOSED_COMMIT_RETRY_MS = 10

interface HoldRequest {
  expiresAt: number
  resolve: (hold: StorageHold) => void
  reject: (error: unknown) => void
}

/**
 * The files and the store of the database that {@link DatabaseUploads} uploads.
 *
 * @internal
 */
export interface UploadParts {
  client: StoreClient
  native: NativePages
  state: RootState
  fetcher: PageFetcher
  shared: SharedStorage
  /** Returns the options of the database. */
  options: () => ResolvedStorage
  /** Called after each upload with its failure, or with `null` when it succeeds. */
  onSettled: (failure: unknown) => void
}

/**
 * Uploads the committed writes of one database while it is open, and the ones that wait on disk after it closes.
 *
 * @internal
 */
export class DatabaseUploads {
  private readonly schedule: UploadSchedule
  private readonly uploader: Uploader
  private readonly checkpoints: CheckpointHold
  private commits: CommitSource | null = null
  private host: StorageHost | null = null
  private closedAt: CommitPosition | null = null
  private canUploadClosed = false
  private fixing: Promise<unknown> | null = null
  private ending = new AbortController()
  private paused = true
  private uploading = false
  private stopListening: () => void = () => {}
  private holds: PieceHold[]
  private holdsChanged = false
  private readonly holdRequests: HoldRequest[] = []
  private waiting = 0
  private failures = 0
  private conflict: StorageError | null = null

  constructor(private readonly parts: UploadParts) {
    const { client, native, state, shared, fetcher } = parts
    this.holds = [...state.root.holds]
    this.checkpoints = new CheckpointHold(native)
    this.uploader = new Uploader(
      client,
      native,
      state,
      shared.blocks,
      fetcher,
      new PieceCollector(client, () => this.host?.rootsInUse?.() ?? []),
      shared.writerId,
    )
    this.schedule = new UploadSchedule(
      () => this.upload(),
      () => this.nextDelay(),
    )
  }

  /** The bytes of committed writes that wait on disk for an upload. */
  get waitingBytes(): number {
    return this.waiting
  }

  /** Whether the disk holds a write that the store lacks, and an upload can store it. */
  get hasWork(): boolean {
    return this.conflict === null && this.uploader.hasChanges()
  }

  private nextDelay(): number {
    const { uploadIntervalMs } = this.parts.options()
    if (this.failures === 0) return uploadIntervalMs
    return Math.max(uploadIntervalMs, Math.min(uploadIntervalMs * 2 ** this.failures, LONGEST_RETRY_DELAY_MS))
  }

  /**
   * Starts to upload the writes of an open database.
   *
   * @param host - The open database.
   */
  attach(host: StorageHost): void {
    const { native } = this.parts
    this.host = host
    this.commits = new CommitSource(native, this.checkpoints, host)
    this.closedAt = null
    this.canUploadClosed = false
    this.ending = new AbortController()
    this.paused = false
    this.stopListening = host.onWrite(() => this.noteWrites())
    this.schedule.resume()
    this.noteWrites()
  }

  /** Counts the bytes that wait on disk, and starts or plans their upload. */
  noteWrites(): void {
    const { native, shared, options } = this.parts
    const { pageSize, pending, backlog, logFrames, logFramesCopied } = native.status()
    this.waiting = (pending - backlog + Math.max(0, logFrames - logFramesCopied)) * pageSize
    shared.waitingBytes.set(this, this.waiting)
    if (this.uploading || !this.hasWork) return
    const isUrgent = this.waiting >= options().uploadPendingBytes || !this.parts.state.root.complete
    if (isUrgent && this.failures === 0) this.schedule.startNow()
    else this.schedule.startLater()
  }

  /**
   * Refuses a write while the bytes that wait for an upload reach a limit.
   *
   * @throws A `StorageError` with `STORAGE_PENDING_LIMIT` when too many bytes wait for an upload, and with
   * `STORAGE_CONFLICT` when another node writes to the database.
   */
  admitWrite(): void {
    if (this.conflict !== null) throw this.conflict
    const { shared, options } = this.parts
    const { maxPendingBytes } = options()
    if (this.waiting < maxPendingBytes && shared.waitingBytes.value < shared.limits.maxPendingBytes) return
    this.noteWrites()
    if (this.waiting >= maxPendingBytes) {
      throw new StorageError(
        `${this.waiting} bytes of writes wait for their upload to the object store, and maxPendingBytes allows ${maxPendingBytes}`,
        'STORAGE_PENDING_LIMIT',
      )
    }
    const { value } = shared.waitingBytes
    if (value >= shared.limits.maxPendingBytes) {
      throw new StorageError(
        `The databases of this registry hold ${value} bytes that wait for their upload to the object store, and storageLimits.maxPendingBytes allows ${shared.limits.maxPendingBytes}`,
        'STORAGE_PENDING_LIMIT',
      )
    }
  }

  /** Uploads every write that commits before this call. */
  run(): Promise<void> {
    return this.schedule.run()
  }

  /** Resolves once no upload keeps SQLite from changing the database file. */
  checkpointsFree(): Promise<void> {
    return this.checkpoints.free()
  }

  /**
   * Uploads every committed write, and keeps the pieces of the root that describes them in the store.
   *
   * @param expiresAt - The time at which the hold ends, in milliseconds since the epoch.
   * @returns The pieces of that root.
   */
  hold(expiresAt: number): Promise<StorageHold> {
    return new Promise((resolve, reject) => {
      this.holdRequests.push({ expiresAt, resolve, reject })
      this.run().catch(error => {
        for (const request of this.holdRequests.splice(0)) request.reject(error)
      })
    })
  }

  /**
   * Ends a hold, so that a later upload can delete its pieces.
   *
   * @param holdId - The identifier of the hold.
   */
  async release(holdId: string): Promise<void> {
    const kept = this.holds.filter(({ id }) => id !== holdId)
    if (kept.length === this.holds.length) return
    this.holds = kept
    this.holdsChanged = true
    await this.run()
  }

  private async upload(): Promise<void> {
    if (this.conflict !== null) throw this.conflict
    const { state, shared, options, onSettled } = this.parts
    const { store } = options()
    this.uploading = true
    try {
      if (this.uploader.hasChanges() || this.holdsChanged) await this.uploadCommit(this.unexpiredHolds())
      while (!state.root.complete && !this.paused) await this.uploadCommit(this.unexpiredHolds())
      if (this.holdRequests.length > 0) await this.recordHolds()
      this.failures = 0
      shared.noteUpload(store, false)
      onSettled(null)
    } catch (err) {
      this.noteFailure(err)
      throw err
    } finally {
      this.uploading = false
      this.noteWrites()
    }
  }

  private noteFailure(err: unknown): void {
    const { shared, options, onSettled } = this.parts
    if (err instanceof StorageError && err.code === 'STORAGE_CONFLICT') this.conflict = err
    else {
      this.failures++
      if (!(err instanceof CommitUnavailable)) shared.noteUpload(options().store, true)
    }
    onSettled(err)
  }

  private unexpiredHolds(): PieceHold[] {
    const now = Date.now()
    return this.holds.filter(({ expiresAt }) => expiresAt > now)
  }

  private async recordHolds(): Promise<void> {
    const { state } = this.parts
    const requests = this.holdRequests.splice(0)
    const { rootPiece } = state
    const pieces = state.table
      .records()
      .filter(({ piece, liveBytes }) => liveBytes > 0 || piece === rootPiece)
      .map(({ piece, byteLength }) => ({ index: piece, byteLength }))
    const added = requests.map(({ expiresAt }) => ({ id: randomBytes(16).toString('hex'), rootPiece, expiresAt }))
    try {
      if (!state.root.complete) {
        throw new StorageError('The store holds no complete copy of the database yet', 'STORAGE_UNAVAILABLE')
      }
      const holds = [...this.unexpiredHolds(), ...added]
      await this.uploadCommit(holds)
      this.holds = holds
    } catch (err) {
      for (const { reject } of requests) reject(err)
      throw err
    }
    for (const [i, { resolve }] of requests.entries()) {
      const hold = added[i]
      if (hold) resolve({ id: hold.id, rootPiece, expiresAt: hold.expiresAt, pieces: [...pieces] })
    }
  }

  private async uploadCommit(holds: readonly PieceHold[]): Promise<void> {
    const { native, shared } = this.parts
    if (this.commits !== null && !this.commits.capturesLog && !this.ending.signal.aborted) await this.awaitOlderReads()
    const { pending, pageSize } = native.status()
    const memory = Math.min(pending * pageSize + LEAST_UPLOAD_MEMORY_BYTES, MOST_UPLOAD_MEMORY_BYTES)
    const source = {
      fixCommit: () => this.fixCommit(AbortSignal.timeout(LONGEST_COMMIT_WAIT_MS)),
      authorize: async () => this.host?.authorizeUpload?.(),
    }
    await shared.uploadMemory.run(memory, () => this.uploader.upload(source, holds))
    this.holdsChanged = false
  }

  private async awaitOlderReads(): Promise<void> {
    const { signal } = this.ending
    try {
      const commit = await this.fixCommit(signal)
      await commit.release()
    } catch (err) {
      if (!signal.aborted) throw err
    }
  }

  private async fixCommit(signal: AbortSignal): Promise<FixedCommit> {
    const { commits } = this
    const fixing = commits === null ? this.fixClosedFile(signal) : commits.fix(signal)
    this.fixing = fixing
    try {
      return await fixing
    } finally {
      this.fixing = null
    }
  }

  private async fixClosedFile(signal: AbortSignal): Promise<FixedCommit> {
    const { closedAt } = this
    if (closedAt === null || !this.canUploadClosed) {
      throw new CommitUnavailable('The database is opening or closing, so its upload waits')
    }
    for (;;) {
      const fixed = await this.checkpoints.take(async () => closedAt)
      if (fixed !== null) return fixed
      await pauseBeforeRetry(CLOSED_COMMIT_RETRY_MS, signal)
    }
  }

  /**
   * Detaches the open database before its connections close, after a last upload when the options ask for one.
   */
  async finish(): Promise<void> {
    this.stopListening()
    this.stopListening = () => {}
    this.paused = true
    this.schedule.suspend()
    if (this.wantsLastUpload()) await this.schedule.run().catch(() => undefined)
    this.ending.abort()
    while (this.fixing !== null) await this.fixing.catch(() => undefined)
    await this.checkpoints.free()
    const { host } = this
    this.host = null
    this.commits = null
    if (host !== null && this.hasWork) this.closedAt = await host.withWriter(readCommitPosition).catch(() => null)
  }

  private wantsLastUpload(): boolean {
    const { state, shared, options } = this.parts
    const { uploadOnClose, store, requestTimeoutMs } = options()
    return (
      uploadOnClose &&
      this.host !== null &&
      this.hasWork &&
      state.root.complete &&
      !shared.failsRecently(store, requestTimeoutMs)
    )
  }

  /**
   * Keeps uploading the closed database until the store holds every write.
   *
   * @returns `false` when the closed file has no commit that an upload can describe.
   */
  continueClosed(): boolean {
    if (this.closedAt === null || !this.hasWork) return false
    this.canUploadClosed = true
    this.paused = false
    this.schedule.resume()
    this.noteWrites()
    return true
  }

  /** Plans the next upload again, after a change of the options. */
  reschedule(): void {
    this.schedule.suspend()
    if (this.paused) return
    this.schedule.resume()
    this.noteWrites()
  }

  /** Keeps the uploads of a closed database from starting while it opens again. */
  prepareReopen(): void {
    this.paused = true
    this.canUploadClosed = false
    this.schedule.suspend()
  }

  /** Resolves once no upload is under way, after which none starts. */
  async stop(): Promise<void> {
    this.paused = true
    this.schedule.suspend()
    await this.schedule.settled()
    this.parts.shared.waitingBytes.set(this, 0)
  }
}
