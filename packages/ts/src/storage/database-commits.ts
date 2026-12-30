import { setTimeout as delay } from 'node:timers/promises'
import type { KeptLog } from '../core/backup/kept-log.js'
import type { StorageHost } from '../core/storage/engine.js'
import { CommitUnavailable } from '../core/storage/errors.js'
import { CheckpointHold, CommitSource, copyLog, pauseBeforeRetry, readCommitPosition } from './commit-source.js'
import { LogGuard } from './log-guard.js'
import type { NativePages } from './native-pages.js'
import type { CommitListener } from './root-pins.js'
import type { CommitPosition, FixedCommit } from './uploader.js'

const LONGEST_CHECKPOINT_WAIT_MS = 30_000
const CLOSED_COMMIT_RETRY_MS = 10

/**
 * Keeps the file of one database at a commit while an upload or the adoption of a root reads it, both while the
 * database is open and after it closes.
 *
 * @internal
 */
export class DatabaseCommits {
  private readonly checkpoints: CheckpointHold
  private source: CommitSource | null = null
  private host: StorageHost | null = null
  private guard: LogGuard | null = null
  private closedAt: CommitPosition | null = null
  private canFixClosed = false
  private logCopied = false
  private readonly fixing = new Set<Promise<unknown>>()
  private ending = new AbortController()

  constructor(private readonly native: NativePages) {
    this.checkpoints = new CheckpointHold(native)
  }

  /** Whether the connections of the database are open. */
  get isOpen(): boolean {
    return this.host !== null
  }

  /**
   * Takes the connections of an open database.
   *
   * @param host - The open database.
   */
  attach(host: StorageHost): void {
    this.host = host
    this.guard = host.keepsLog ? new LogGuard(() => host.openReader()) : null
    this.source = new CommitSource(this.native, this.checkpoints, host, this.guard)
    this.closedAt = null
    this.canFixClosed = false
    this.ending = new AbortController()
  }

  /** Keeps the frames of the write-ahead log until the continuous backup of the open database captures them. */
  get keptLog(): KeptLog {
    const { checkpoints, guard } = this
    return {
      isStored: true,
      isFree: checkpoints.isFree,
      untilFree: async () => {
        if (checkpoints.isFree) return
        await Promise.race([checkpoints.free(), delay(LONGEST_CHECKPOINT_WAIT_MS, undefined, { ref: false })])
      },
      confirm: async () => guard?.confirm(),
      release: async () => guard?.release(),
    }
  }

  /** Waits until no read of an older commit keeps SQLite from copying the write-ahead log, or the database closes. */
  async awaitOlderReads(): Promise<void> {
    if (this.source === null || this.ending.signal.aborted) return
    const { signal } = this.ending
    try {
      const commit = await this.fix(signal)
      await commit.release()
    } catch (err) {
      if (!signal.aborted) throw err
    }
  }

  /** Returns the newest commit of the open database. */
  newest(): Promise<CommitPosition> {
    if (this.host === null) throw new CommitUnavailable('The database is opening or closing, so its backup waits')
    return this.host.withWriter(readCommitPosition)
  }

  /**
   * Keeps the file at its newest commit.
   *
   * @param signal - Ends the wait for older reads.
   * @param atCommit - Receives the writer at that commit. A closed database has no writer, so the call fails there.
   * @returns The commit, which the caller releases.
   */
  async fix(signal: AbortSignal, atCommit?: CommitListener): Promise<FixedCommit> {
    const { source } = this
    const fixing = source === null ? this.fixClosedFile(signal, atCommit) : source.fix(signal, atCommit)
    this.fixing.add(fixing)
    try {
      return await fixing
    } finally {
      this.fixing.delete(fixing)
    }
  }

  private async fixClosedFile(signal: AbortSignal, atCommit?: CommitListener): Promise<FixedCommit> {
    const { closedAt } = this
    if (closedAt === null || !this.canFixClosed || atCommit !== undefined) {
      throw new CommitUnavailable('The database is opening or closing, so its upload waits')
    }
    for (;;) {
      const fixed = await this.checkpoints.take(async () => closedAt)
      if (fixed !== null) return fixed
      await pauseBeforeRetry(CLOSED_COMMIT_RETRY_MS, signal)
    }
  }

  /**
   * Gives up the connections of the database before they close.
   *
   * @param continues - Whether uploads can continue on the closed file, which needs the last commit.
   */
  async end(continues: () => boolean): Promise<void> {
    this.ending.abort()
    this.source = null
    while (this.fixing.size > 0) await Promise.allSettled([...this.fixing])
    await this.checkpoints.free()
    const { host, guard } = this
    this.guard = null
    await guard?.release()
    this.host = null
    this.logCopied = false
    if (host === null || !continues()) return
    await host
      .withWriter(async writer => {
        const isCopied = await copyLog(writer)
        this.closedAt = await readCommitPosition(writer)
        this.logCopied = isCopied
      })
      .catch(() => undefined)
  }

  /**
   * Lets an upload read the closed file.
   *
   * @param hasLog - Whether SQLite leaves the write-ahead log on disk, as it does while another process reads the file.
   * @returns `false` when the closed file has no commit that an upload can describe.
   */
  continueClosed(hasLog: boolean): boolean {
    if (this.closedAt === null || (hasLog && !this.logCopied)) return false
    this.canFixClosed = true
    return true
  }

  /** Keeps an upload from reading the closed file while the database opens again. */
  prepareReopen(): void {
    this.canFixClosed = false
  }
}
