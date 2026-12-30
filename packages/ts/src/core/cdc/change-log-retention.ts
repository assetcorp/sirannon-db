import type { SQLiteConnection } from '../driver/types.js'
import { CHANGES_TABLE, DEVICE_CURSORS_TABLE } from '../internal-tables.js'
import { ColumnVersionConversion } from '../sync/column-versions/conversion.js'
import { selectTableExists } from '../system-catalog/index.js'
import { type ChangeLogExpiry, expiryFromNow, readChangeLogExpiry, readOldestChangeExpiry } from './change-log-batch.js'
import type { ChangeLogBound } from './change-log-holds.js'
import { startBackgroundTimer } from './change-log-pacing.js'
import { ChangeLogPruner, type ChangeLogPrunerDeps } from './change-log-pruner.js'
import type { ChangeRetentionOptions } from './device-retention.js'
import type { ChangeRetentionPolicy, ServerChangeRetention } from './server-retention.js'
import { goesUnserved, type RunInTransaction, ServerSettingsRecord } from './server-settings-record.js'

const POLLS_PER_PASS = 100
const SHORTEST_SPACING_MS = 100
const LONGEST_SPACING_MS = 60_000
const PASSES_PER_RETENTION_WINDOW = 60
const LONGEST_RETRY_MS = 3_600_000
const FAILURES_BEFORE_REPORT = 5
const SHORTEST_CLOSE_BUDGET_MS = 50
const LONGEST_CLOSE_BUDGET_MS = 1_000
const CLOSE_BUDGET_SHARE = 1 / 4
const DUE_NOW = 0

/**
 * The settings and calls that a {@link ChangeLogRetention} works through.
 *
 * @internal
 */
export interface ChangeLogRetentionDeps extends ChangeLogPrunerDeps {
  servers: ServerChangeRetention
  /** The retention settings that the database was opened with. */
  options: ChangeRetentionOptions
  pollIntervalMs: number
  /** Runs a read of the change log on a connection that leaves the writer free. */
  readChangeLog: <T>(read: (conn: SQLiteConnection) => Promise<T>) => Promise<T>
  /** Runs a call outside the write that the caller may hold. */
  detached: <T>(op: () => T) => T
  /** Receives the error of the fifth prune in a row to fail. */
  onFailing: (error: unknown) => void
}

/**
 * Keeps the change log of one open database within its retention window, whether or not anybody reads the log.
 *
 * The database sets one timer for the moment at which its oldest change or device cursor passes its window, and sets
 * none while the log is empty, so an idle database costs nothing. A pass starts no sooner than 100 poll intervals
 * after the one before, and no sooner than a sixtieth of the window, up to one minute. While neither the options, a
 * server, nor the file says how long to keep changes and device cursors, the first pass waits for a minute, so that a
 * server that keeps them for longer than the default can start first. A pass that a reader or another node holds back
 * tries again after a wait that doubles up to the length of the window, and at once when the holder reports progress.
 *
 * @internal
 */
export class ChangeLogRetention {
  private readonly pruner: ChangeLogPruner
  private readonly record: ServerSettingsRecord
  private readonly conversion: ColumnVersionConversion
  private readonly removeListeners: (() => void)[]
  private readonly openedAt = performance.now()
  private policy: ChangeRetentionPolicy
  private expiry: ChangeLogExpiry = { changes: null, cursors: null }
  private recording = false
  private hasCursors = false
  private passStartedAt = Number.NEGATIVE_INFINITY
  private notBefore: number
  private held = false
  private progressed = false
  private retryMs = 0
  private failures = 0
  private passed = false
  private passing: Promise<void> | null = null
  private timer: ReturnType<typeof setTimeout> | null = null
  private timerAt = 0
  private stopped = false

  constructor(private readonly deps: ChangeLogRetentionDeps) {
    this.pruner = new ChangeLogPruner(deps)
    this.record = new ServerSettingsRecord({
      ...deps,
      pruner: this.pruner,
      refresh: () => this.applyServerSettings(),
    })
    this.conversion = new ColumnVersionConversion({ ...deps, pruner: this.pruner })
    this.policy = this.record.policy()
    this.notBefore = this.firstPassAt()
    this.removeListeners = [
      deps.servers.onChange(() => this.applyServerSettings()),
      deps.engines.onChange(() => this.enginesChanged()),
    ]
  }

  /**
   * Reads what the log of a database that has just opened holds. A read that fails counts as a full log, so that the
   * first pass reads it again.
   *
   * @param conn - The writer connection.
   */
  async open(conn: SQLiteConnection): Promise<void> {
    await this.conversion.open(conn)
    try {
      if (!(await selectTableExists(conn, CHANGES_TABLE))) return
      this.recording = true
      this.hasCursors = await selectTableExists(conn, DEVICE_CURSORS_TABLE)
      await this.record.read(conn)
      this.policy = this.record.policy()
      const cursors = this.hasCursors ? DUE_NOW : null
      this.expiry = { changes: await readOldestChangeExpiry(conn, this.policy), cursors }
    } catch {
      this.recording = true
      this.expiry = { changes: DUE_NOW, cursors: null }
    }
    this.notBefore = this.firstPassAt()
    this.keepServerSettings()
    this.schedule()
  }

  /** Records that this process has started to record changes in this database. */
  recordsChanges(): void {
    this.recording = true
    this.keepServerSettings()
  }

  /** Records that a write may have added a change to the log, for the writer lock to call each time a hold ends. */
  readonly noteWrite = (): void => {
    if (!this.recording || this.stopped) return
    this.record.noteWrite()
    const latest = expiryFromNow(this.policy.retentionMs)
    if (this.expiry.changes !== null && this.expiry.changes <= latest) return
    this.expiry.changes = latest
    this.schedule()
  }

  /** Records that a device acknowledged changes, which starts the retention window of its cursor. */
  noteDeviceAcknowledgements(): void {
    this.expiry.cursors ??= expiryFromNow(this.policy.cursorRetentionMs)
    this.noteProgress()
    this.schedule()
  }

  /** Records that a reader or another node has read further, so that a pass that it held back starts again soon. */
  noteProgress(): void {
    this.progressed = true
    this.retryMs = 0
    if (!this.held) return
    this.notBefore = Math.min(this.notBefore, this.passStartedAt + this.spacing())
    this.schedule()
  }

  /** Converts the column versions of an earlier release, because this node has become able to write them for its group. */
  recheckColumnVersions(): void {
    this.conversion.recheck()
  }

  /**
   * Keeps the changes above a bound out of reach of every later pass.
   *
   * @param bound - The bound, which every batch reads again.
   * @returns A function that removes the bound.
   */
  hold(bound: ChangeLogBound): () => void {
    const remove = this.pruner.holds.add(bound)
    return () => {
      remove()
      this.noteProgress()
    }
  }

  /** Waits for the batch that is deleting changes now, if any, which may have read the bounds before the caller changed one. */
  settle(): Promise<void> {
    return this.pruner.settle()
  }

  /** Cancels the timer and ends the pass under way after its current batch. */
  stop(): void {
    this.stopped = true
    this.cancelTimer()
    this.pruner.stop()
    this.record.stop()
    this.conversion.stop()
    for (const remove of this.removeListeners) remove()
  }

  /**
   * Stops, waits for the work under way, and prunes for a quarter of the time that the database was open, up to one
   * second, when expired changes remain and no pass has finished, so that a process that opens the database for only
   * a few seconds at a time bounds its log too. While nothing says how long to keep the changes, it prunes only a file
   * that has gone without a server for an hour, because a server with a longer window may be about to start.
   */
  async close(): Promise<void> {
    this.stop()
    await this.passing
    await this.record.settle()
    await this.conversion.settle()
    if (!this.recording || this.deps.engines.registered || this.pruner.access !== 'ready') return
    try {
      await this.record.close()
      if (!this.passed && isDue(this.expiry)) await this.pruneBeforeClose()
    } catch {}
  }

  private async pruneBeforeClose(): Promise<void> {
    await this.readRecord()
    const write: RunInTransaction = work => this.pruner.write(work)
    if (!this.windowsKnown && !(await goesUnserved(this.deps.readChangeLog, write))) return
    const share = (performance.now() - this.openedAt) * CLOSE_BUDGET_SHARE
    const budgetMs = Math.min(LONGEST_CLOSE_BUDGET_MS, Math.max(SHORTEST_CLOSE_BUDGET_MS, share))
    await this.pruner.pruneBeforeClose(this.policy, budgetMs)
  }

  private applyServerSettings(): void {
    const previous = this.policy
    this.policy = this.record.policy()
    this.expiry = {
      changes: movedExpiry(this.expiry.changes, previous.retentionMs, this.policy.retentionMs),
      cursors: movedExpiry(this.expiry.cursors, previous.cursorRetentionMs, this.policy.cursorRetentionMs),
    }
    if (this.passStartedAt === Number.NEGATIVE_INFINITY) this.notBefore = this.firstPassAt()
    this.keepServerSettings()
    this.noteProgress()
    this.schedule()
  }

  private enginesChanged(): void {
    const { engines } = this.deps
    if (engines.registered) this.recording = true
    if (this.recording && !engines.pooled) this.expiry.changes = DUE_NOW
    this.keepServerSettings()
    this.noteProgress()
    this.schedule()
    this.conversion.check()
  }

  private keepServerSettings(): void {
    if (this.recording) this.record.keep()
  }

  private async readRecord(): Promise<void> {
    if (this.deps.servers.settings !== null) return
    await this.deps.readChangeLog(conn => this.record.read(conn))
    this.policy = this.record.policy()
  }

  private schedule(): void {
    if (this.stopped || this.passing !== null) return
    const at = this.nextPassAt()
    if (at === null) {
      this.cancelTimer()
      return
    }
    if (this.timer !== null) {
      if (this.timerAt <= at) return
      this.cancelTimer()
    }
    this.timerAt = at
    this.timer = startBackgroundTimer(this.wake, at - performance.now())
  }

  private nextPassAt(): number | null {
    if (this.pruner.access === 'never') return null
    const due = earlierOf(this.expiry.changes, this.expiry.cursors)
    if (due === null || due === Number.POSITIVE_INFINITY) return null
    return Math.max(this.notBefore, performance.now() + due - Date.now())
  }

  private cancelTimer(): void {
    if (this.timer === null) return
    clearTimeout(this.timer)
    this.timer = null
  }

  private readonly wake = (): void => {
    this.timer = null
    const at = this.nextPassAt()
    if (at === null || at > performance.now()) {
      this.schedule()
      return
    }
    if (this.pruner.access !== 'ready') {
      this.notBefore = performance.now() + this.spacing()
      this.schedule()
      return
    }
    this.passing = this.deps
      .detached(() => this.pass())
      .finally(() => {
        this.passing = null
        this.keepServerSettings()
        this.schedule()
      })
  }

  private async pass(): Promise<void> {
    this.passStartedAt = performance.now()
    this.progressed = false
    this.expiry = { changes: null, cursors: null }
    try {
      let deleted = 0
      await this.readRecord()
      let next = await this.readExpiry()
      if (isDue(next)) {
        deleted = await this.pruner.prune(this.policy)
        next = await this.readExpiry()
      }
      this.held = deleted === 0 && isDue(next)
      this.expiry = {
        changes: earlierOf(this.expiry.changes, next.changes),
        cursors: earlierOf(this.expiry.cursors, next.cursors),
      }
      this.failures = 0
      this.passed = true
    } catch (error) {
      this.held = true
      this.expiry.changes = DUE_NOW
      this.failures++
      if (this.failures === FAILURES_BEFORE_REPORT && !this.stopped) this.deps.onFailing(error)
    }
    if (this.expiry.changes === null && this.writesUnseen())
      this.expiry.changes = expiryFromNow(this.policy.retentionMs)
    this.retryMs = this.nextRetryMs()
    this.notBefore = this.passStartedAt + Math.max(this.spacing(), this.retryMs)
  }

  private readExpiry(): Promise<ChangeLogExpiry> {
    return this.deps.readChangeLog(conn => readChangeLogExpiry(conn, this.policy))
  }

  private firstPassAt(): number {
    return this.openedAt + (this.windowsKnown ? this.pollSpacing() : LONGEST_SPACING_MS)
  }

  private get windowsKnown(): boolean {
    if (this.record.known) return true
    const { cdcRetention, deviceCursorRetention, maxChangesHeldForDevice } = this.deps.options
    if (cdcRetention === undefined) return false
    return !this.hasCursors || (deviceCursorRetention !== undefined && maxChangesHeldForDevice !== undefined)
  }

  private writesUnseen(): boolean {
    return this.deps.engines.registered && !this.deps.engines.pooled
  }

  private nextRetryMs(): number {
    if (!this.held || this.progressed) return 0
    const spacing = this.spacing()
    const window = this.policy.retentionMs > 0 ? Math.min(LONGEST_RETRY_MS, this.policy.retentionMs) : spacing
    return Math.min(Math.max(spacing, window), Math.max(spacing, this.retryMs * 2))
  }

  private spacing(): number {
    const { retentionMs } = this.policy
    const share = retentionMs > 0 ? retentionMs / PASSES_PER_RETENTION_WINDOW : 0
    return Math.max(this.pollSpacing(), Math.min(LONGEST_SPACING_MS, share))
  }

  private pollSpacing(): number {
    const spacing = this.deps.pollIntervalMs * POLLS_PER_PASS
    return spacing > SHORTEST_SPACING_MS ? Math.min(LONGEST_SPACING_MS, spacing) : SHORTEST_SPACING_MS
  }
}

function isDue({ changes, cursors }: ChangeLogExpiry): boolean {
  const due = earlierOf(changes, cursors)
  return due !== null && due <= Date.now()
}

function earlierOf(a: number | null, b: number | null): number | null {
  if (a === null) return b
  if (b === null) return a
  return a < b ? a : b
}

function movedExpiry(expiry: number | null, previousWindowMs: number, windowMs: number): number | null {
  if (expiry === null) return null
  if (windowMs === Number.POSITIVE_INFINITY) return windowMs
  const moved = expiry - previousWindowMs + windowMs
  return Number.isFinite(moved) ? moved : DUE_NOW
}
