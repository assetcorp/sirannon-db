import type { KeptLog } from '../core/backup/kept-log.js'
import type { StorageHost } from '../core/storage/engine.js'
import { CommitUnavailable, StorageError } from '../core/storage/errors.js'
import type {
  GroupRoot,
  PinnedGroupRoot,
  ReplicaStart,
  StorageLeader,
  StorageMember,
  UploadPlan,
} from '../core/storage/group.js'
import type { StorageHold } from '../core/storage/types.js'
import { DatabaseCommits } from './database-commits.js'
import type { PieceHold } from './format.js'
import { claimDatabase } from './leader-claim.js'
import { PendingWrites } from './pending-writes.js'
import { PieceCollector } from './piece-collector.js'
import { RootAdoption } from './root-adoption.js'
import { type CommitListener, type PinnedRoot, RootPins } from './root-pins.js'
import { UploadHolds } from './upload-holds.js'
import type { UploadParts } from './upload-parts.js'
import { assertUploads, planUpload, type UploadRole } from './upload-role.js'
import { UploadSchedule } from './upload-schedule.js'
import { type CommitPosition, Uploader } from './uploader.js'

const LONGEST_COMMIT_WAIT_MS = 30_000
const LONGEST_RETRY_DELAY_MS = 60_000

/**
 * Uploads the committed writes of one database while it is open, and the ones that wait on disk after it closes. On a
 * replica of a group, the class follows the roots that the primary uploads.
 *
 * @internal
 */
export class DatabaseUploads implements StorageMember {
  private readonly schedule: UploadSchedule
  private readonly uploader: Uploader
  private readonly collector: PieceCollector
  private readonly commits: DatabaseCommits
  private readonly adoption: RootAdoption
  private readonly holds: UploadHolds
  private readonly pending: PendingWrites
  private readonly pins = new RootPins()
  private isOpen = false
  private paused = true
  private uploading = false
  private stopListening: () => void = () => {}
  private role: UploadRole = 'alone'
  private leader: StorageLeader | null = null
  private claimed = true
  private failures = 0
  private conflict: StorageError | null = null

  constructor(private readonly parts: UploadParts) {
    const { client, writerId, native, state, shared, fetcher, options } = parts
    this.holds = new UploadHolds(state)
    this.pending = new PendingWrites(native, shared, options)
    this.commits = new DatabaseCommits(native)
    this.adoption = new RootAdoption({ client, native, state, fetcher, commits: this.commits })
    const rootsInUse = () => ({
      pinned: this.pins.pieces,
      ...(this.leader && { oldestOfGroup: this.leader.oldestRootInUse() }),
    })
    this.collector = new PieceCollector(client, rootsInUse, () => this.authorize())
    this.uploader = new Uploader(client, native, state, shared.blocks, fetcher, writerId, () =>
      this.collector.collect(state),
    )
    this.schedule = new UploadSchedule(
      () => this.upload(),
      () => this.nextDelay(),
    )
  }

  private get uploadsHere(): boolean {
    return this.role !== 'waiting' && this.role !== 'follower'
  }

  /** Whether another node of a replication group takes the writes of the database. */
  get isReplica(): boolean {
    return this.role === 'follower' || this.role === 'separate replica'
  }

  /** Whether the disk holds a write that the store lacks, and an upload can store it. */
  get hasWork(): boolean {
    return this.uploadsHere && this.conflict === null && this.uploader.hasChanges()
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
    this.isOpen = true
    this.commits.attach(host)
    this.stopListening = host.onWrite(() => this.noteWrites())
    this.start()
  }

  private start(): void {
    this.paused = false
    this.schedule.resume()
    this.noteWrites()
  }

  /** Counts the bytes that wait on disk, and starts or plans their upload. */
  noteWrites(): void {
    if (this.role === 'follower') this.pending.clear()
    else this.pending.count()
    if (this.uploading || this.paused || !this.hasWork) return
    const isUrgent = this.pending.reachesUploadSize || !this.parts.state.root.complete
    if (isUrgent && this.failures === 0) this.schedule.startNow()
    else this.schedule.startLater()
  }

  /**
   * Refuses a write while the bytes that wait for an upload reach a limit. A replica admits every write, because its
   * primary limits them.
   *
   * @throws A `StorageError` with `STORAGE_PENDING_LIMIT` when too many bytes wait for an upload, and with
   * `STORAGE_CONFLICT` when another node writes to the database.
   */
  admitWrite(): void {
    if (this.isReplica) return
    if (this.conflict !== null) throw this.conflict
    this.pending.admit()
  }

  /** Uploads every write that commits before this call. */
  run(): Promise<void> {
    return this.schedule.run()
  }

  /** Keeps the frames of the write-ahead log until the continuous backup of the open database captures them. */
  get keptLog(): KeptLog {
    return this.commits.keptLog
  }

  /**
   * Uploads every committed write, and keeps the pieces of the root that describes them in the store.
   *
   * @param expiresAt - The time at which the hold ends, in milliseconds since the epoch.
   * @returns The pieces of that root.
   */
  hold(expiresAt: number): Promise<StorageHold> {
    const hold = this.holds.request(expiresAt)
    this.run().catch(error => this.holds.reject(error))
    return hold
  }

  /**
   * Uploads every committed write, and keeps the root that describes them readable for an operation of this process.
   *
   * @param atCommit - Receives the writer at the commit of that root.
   * @returns The root, which the caller releases.
   */
  pin(atCommit: CommitListener): Promise<PinnedRoot> {
    const pinned = this.pins.request(atCommit)
    this.run().catch(error => this.pins.reject(error))
    return pinned
  }

  /** Confirms that this node can write to the store. */
  readonly authorize = async (commit?: CommitPosition): Promise<void> => {
    const { leader } = this
    assertUploads(this.role)
    await leader?.authorize(commit)
    if (this.leader !== leader) throw new CommitUnavailable('The replication group changes its primary')
    assertUploads(this.role)
  }

  /**
   * Waits on a replica until the newest root of the primary has every commit that this replica has at the call, and
   * keeps the pieces of that root in the store.
   *
   * @param signal - Ends the wait.
   * @returns The root, which the caller releases, or `null` on a node that uploads the database.
   */
  async pinFollowed(signal: AbortSignal): Promise<PinnedRoot | null> {
    const isCurrent = await this.adoption.awaitNewestCommit(() => this.role === 'follower', signal)
    return isCurrent ? this.pins.pin(this.parts.state) : null
  }

  /**
   * Ends a hold, so that a later upload can delete its pieces.
   *
   * @param holdId - The identifier of the hold.
   */
  async release(holdId: string): Promise<void> {
    assertUploads(this.role)
    if (this.holds.release(holdId)) await this.run()
  }

  private async upload(): Promise<void> {
    assertUploads(this.role)
    if (this.conflict !== null) throw this.conflict
    const { holds, pins } = this
    const { state, shared, options, onSettled } = this.parts
    const { store } = options()
    this.uploading = true
    pins.take()
    try {
      if (!this.claimed) await this.claim()
      const hasWork = pins.isPinning || holds.hasChanges || this.uploader.hasChanges()
      if (hasWork) await this.uploadCommit(holds.unexpired)
      while (!state.root.complete && !this.paused) await this.uploadCommit(holds.unexpired)
      pins.settle(state)
      await holds.record(recorded => this.uploadCommit(recorded))
      if (this.claimed && state.root.complete) this.leader?.announce(state.position)
      this.failures = 0
      shared.noteUpload(store, false)
      onSettled(null)
    } catch (err) {
      pins.reject(err)
      this.noteFailure(err)
      throw err
    } finally {
      this.uploading = false
      this.noteWrites()
    }
  }

  private async claim(): Promise<void> {
    const { leader, adoption } = this
    const { client, state, writerId } = this.parts
    if (leader === null) return
    await this.authorize()
    await state.exclusively(() => claimDatabase({ client, state, adoption, leader, writerId }))
    if (this.leader === leader) this.claimed = true
  }

  private noteFailure(err: unknown): void {
    const { shared, options, onSettled } = this.parts
    const isConflict = err instanceof StorageError && err.code === 'STORAGE_CONFLICT'
    if (isConflict && this.leader === null) this.conflict = err
    else {
      this.failures++
      if (isConflict) this.claimed = false
      else if (!(err instanceof CommitUnavailable)) shared.noteUpload(options().store, true)
    }
    onSettled(err)
  }

  private async uploadCommit(holds: readonly PieceHold[]): Promise<void> {
    const { native, shared } = this.parts
    await this.commits.awaitOlderReads()
    const { pending, pageSize } = native.status()
    const source = {
      fixCommit: () => this.commits.fix(AbortSignal.timeout(LONGEST_COMMIT_WAIT_MS), this.commitListener),
      authorize: this.authorize,
    }
    await shared.withUploadMemory(pending * pageSize, () => this.uploader.upload(source, holds))
  }

  private get commitListener(): CommitListener | undefined {
    const { leader, pins } = this
    if (leader === null) return pins.isPinning ? pins.noteCommit : undefined
    return async writer => {
      leader.noteCommit()
      await pins.noteCommit(writer)
    }
  }

  get root(): GroupRoot {
    return this.parts.state.position
  }

  get oldestPieceInUse(): number {
    const { rootPiece, savedRootPiece } = this.parts.state
    return Math.min(rootPiece, savedRootPiece, ...this.pins.pieces)
  }

  private take(role: UploadRole, leader: StorageLeader | null): void {
    if (this.role === role && this.leader === leader) return
    this.role = role
    this.leader = leader
    this.claimed = leader === null
    this.conflict = null
    this.failures = 0
    if (role === 'alone' || role === 'separate replica') this.adoption.releasePages()
    this.noteWrites()
  }

  lead(leader: StorageLeader): void {
    this.take('primary', leader)
  }

  follow(): void {
    this.take('follower', null)
  }

  wait(): void {
    this.take('waiting', null)
  }

  uploadAlone(onReplica: boolean, leader: StorageLeader | null = null): void {
    this.take(onReplica ? 'separate replica' : 'alone', leader)
  }

  async adopt(root: GroupRoot): Promise<boolean> {
    if (this.role !== 'follower') return false
    try {
      const adopted = await this.adoption.adopt(root, () => this.role === 'follower')
      this.parts.onSettled(null)
      return adopted
    } catch (err) {
      this.parts.onSettled(err)
      throw err
    }
  }

  async pinForReplica({ startsAt, canConfirm, atCommit }: ReplicaStart): Promise<PinnedGroupRoot | null> {
    const { state } = this.parts
    if (this.role === 'primary' && !this.claimed) await this.claim()
    if (this.role !== 'primary' || !this.claimed || !state.root.complete) return null
    const isUsable = startsAt(state.position)
    if (!isUsable && !canConfirm()) return null
    const { position, release } = isUsable ? this.pins.pin(state) : await this.pin(async () => atCommit())
    return { root: position, release }
  }

  removeUnusedPieces(): void {
    const { state } = this.parts
    if (this.leader === null || !this.claimed) return
    state.exclusively(() => this.collector.collect(state)).catch(() => undefined)
  }

  /**
   * Detaches the open database before its connections close, after a last upload when the options ask for one. A
   * database with a continuous backup captures its write-ahead log or gives up its chain first, because SQLite can write
   * over the log after this call.
   *
   * @param skipsLastUpload - Whether to leave out that upload.
   */
  async finish(skipsLastUpload = false): Promise<void> {
    this.stopListening()
    this.stopListening = () => {}
    this.paused = true
    this.schedule.suspend()
    if (!skipsLastUpload && this.wantsLastUpload()) await this.schedule.run().catch(() => undefined)
    await this.commits.end(() => this.hasWork)
    this.adoption.releasePages()
    this.isOpen = false
  }

  get uploadPlan(): UploadPlan | null {
    return this.conflict === null && this.uploader.hasChanges() ? planUpload(this.parts, this.role) : null
  }

  private wantsLastUpload(): boolean {
    return this.leader === null && this.isOpen && this.hasWork && this.uploadPlan?.beforeClose === true
  }

  /**
   * Keeps uploading the closed database until the store holds every write.
   *
   * @param hasLog - Whether SQLite leaves the write-ahead log on disk.
   * @returns `false` when the closed file has no commit that an upload can describe.
   */
  continueClosed(hasLog: boolean): boolean {
    if (!this.hasWork || this.leader !== null || !this.commits.continueClosed(hasLog)) return false
    this.start()
    return true
  }

  /** Plans the next upload again, after a change of the options. */
  reschedule(): void {
    this.schedule.suspend()
    if (!this.paused) this.start()
  }

  /**
   * Keeps the uploads of a closed database from starting while it opens again.
   *
   * @param waitsForGroup - Whether a replication group chooses the node that uploads the database.
   */
  prepareReopen(waitsForGroup: boolean): void {
    this.paused = true
    this.commits.prepareReopen()
    this.schedule.suspend()
    this.take(waitsForGroup ? 'waiting' : 'alone', null)
  }

  /** Resolves once no upload is under way, after which none starts. */
  async stop(): Promise<void> {
    this.paused = true
    this.schedule.suspend()
    await this.schedule.settled()
    this.pending.clear()
  }
}
