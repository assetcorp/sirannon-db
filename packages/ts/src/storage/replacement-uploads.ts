import { randomBytes } from 'node:crypto'
import { StorageError } from '../core/storage/errors.js'
import type { ResolvedStorage } from '../core/storage/options.js'
import type { SharedStorage } from './shared-storage.js'
import type { SideFile } from './side-file.js'
import { UploadSchedule } from './upload-schedule.js'
import type { Uploader } from './uploader.js'

const NO_LIMIT = 0
const CHECK_INTERVAL_MS = 25
const FIRST_RETRY_DELAY_MS = 500
const LONGEST_RETRY_DELAY_MS = 30_000
const LEAST_PENDING_BYTES = 8 * 1024 * 1024
const MOST_BYTES_BEFORE_UPLOAD = 32 * 1024 * 1024

/**
 * Uploads the pages of a replacement while a statement writes them. A write waits while too many pages wait for their
 * upload, so that a copy of a large database takes little disk space.
 *
 * @internal
 */
export class ReplacementUploads {
  private readonly schedule: UploadSchedule
  private readonly timer: ReturnType<typeof setInterval>
  private readonly threshold: number
  private failures = 0
  private stopped = false
  private stoppedBy: StorageError | null = null

  /**
   * @param file - The replacement.
   * @param uploader - Uploads its pages.
   * @param shared - The limits of the registry.
   * @param options - The options of the database.
   * @param authorize - Confirms that this node can write to the store.
   * @param mostFailures - The number of uploads that can fail one after another while the store gives no answer. The
   * uploads have no such limit by default.
   */
  constructor(
    private readonly file: SideFile,
    private readonly uploader: Uploader,
    private readonly shared: SharedStorage,
    options: ResolvedStorage,
    private readonly authorize: () => Promise<void>,
    private readonly mostFailures = Number.POSITIVE_INFINITY,
  ) {
    const mostPendingBytes = Math.max(options.uploadPendingBytes, LEAST_PENDING_BYTES)
    this.threshold = Math.min(mostPendingBytes / 2, MOST_BYTES_BEFORE_UPLOAD)
    file.native.limitPending(Math.floor(mostPendingBytes / file.native.status().pageSize))
    this.schedule = new UploadSchedule(
      () => this.upload(),
      () => Math.min(FIRST_RETRY_DELAY_MS * 2 ** this.failures, LONGEST_RETRY_DELAY_MS),
    )
    this.timer = setInterval(() => this.check(), CHECK_INTERVAL_MS)
    this.timer.unref()
  }

  /** The failure that ends the uploads, or `null` while they proceed. */
  get failure(): StorageError | null {
    return this.stoppedBy
  }

  private check(): void {
    const { pending, pageSize } = this.file.native.status()
    if (pending * pageSize < this.threshold) return
    if (this.failures === 0) this.schedule.startNow()
    else this.schedule.startLater()
  }

  private async upload(): Promise<void> {
    if (this.stoppedBy !== null) return
    const { native } = this.file
    const { pending, pageSize } = native.status()
    const source = {
      authorize: this.authorize,
      fixCommit: async () => ({
        commitId: randomBytes(16).toString('hex'),
        sequence: 0n,
        order: 0n,
        pages: native.status().pages,
        release: async () => undefined,
      }),
    }
    try {
      await this.shared.withUploadMemory(pending * pageSize, () => this.uploader.upload(source, []))
      this.failures = 0
      this.file.noteCache()
    } catch (err) {
      this.failures++
      const isOutage = err instanceof StorageError && err.code === 'STORAGE_UNAVAILABLE'
      if (isOutage && this.failures < this.mostFailures) return
      this.stoppedBy =
        err instanceof StorageError
          ? err
          : new StorageError('The upload of the replacement fails', 'STORAGE_UNAVAILABLE', err)
      this.file.noteFailure(this.stoppedBy)
      this.file.abandon()
    }
  }

  /** Ends the uploads and the limit on the pages that wait for one, and resolves once no upload is under way. */
  async stop(): Promise<void> {
    if (this.stopped) return
    this.stopped = true
    clearInterval(this.timer)
    this.file.native.limitPending(NO_LIMIT)
    this.schedule.suspend()
    await this.schedule.settled()
  }
}
