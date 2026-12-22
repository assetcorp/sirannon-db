import type { SQLiteConnection } from '../driver/types.js'
import {
  lockMetaTable,
  type StoredServerSettings,
  selectServerSettings,
  selectUnservedSince,
  upsertServerSettings,
  upsertUnservedSince,
} from '../system-catalog/index.js'
import { startBackgroundTimer } from './change-log-pacing.js'
import type { ChangeLogPruner } from './change-log-pruner.js'
import { type ChangeRetentionOptions, DEFAULT_CHANGE_LOG_RETENTION_MS } from './device-retention.js'
import { type ChangeRetentionPolicy, type ServerChangeRetention, widest, withDefaults } from './server-retention.js'

const FIRST_RETRY_MS = 1_000
const LONGEST_RETRY_MS = 60_000
const DEFAULT_SERVER_SETTINGS: StoredServerSettings = withDefaults({})

/**
 * Runs work inside a write transaction of the database.
 *
 * @internal
 */
export type RunInTransaction = (work: (tx: SQLiteConnection) => Promise<void>) => Promise<void>

/**
 * The settings and calls that a {@link ServerSettingsRecord} works through.
 *
 * @internal
 */
export interface ServerSettingsRecordDeps {
  servers: ServerChangeRetention
  /** The retention settings that the database was opened with. */
  options: ChangeRetentionOptions
  pruner: ChangeLogPruner
  /** Runs a call outside the write that the caller may hold. */
  detached: <T>(op: () => T) => T
  /** Applies {@link ServerSettingsRecord.policy} again and calls {@link ServerSettingsRecord.keep}. */
  refresh: () => void
}

/**
 * Keeps the change-log settings of the server that serves one database in the database file, so that a process that
 * opens the file without that server, such as the same application before its server starts, prunes by them too.
 *
 * A file whose server uses every default setting and accepts no pushes from devices holds no record, because a process
 * without a server applies the same settings to it. For a minute after the first server of a process starts, the
 * stored settings apply together with the settings of that server, so that a second server with a longer window can
 * start too.
 *
 * @internal
 */
export class ServerSettingsRecord {
  private stored: StoredServerSettings | null = null
  private saving: Promise<void> | null = null
  private awaitsWriter = false
  private retryMs = 0
  private timer: ReturnType<typeof setTimeout> | null = null
  private timerAt = 0
  private stopped = false

  constructor(private readonly deps: ServerSettingsRecordDeps) {}

  /** Whether a server of this process has ever served the database, or the file holds the settings of one. */
  get known(): boolean {
    return this.deps.servers.settings !== null || this.stored !== null
  }

  /** Returns the policy that applies to the database. */
  policy(): ChangeRetentionPolicy {
    const { options } = this.deps
    const settings = this.applicable(this.stored) ?? DEFAULT_SERVER_SETTINGS
    return {
      retentionMs: options.cdcRetention ?? settings.cdcRetention,
      cursorRetentionMs: options.deviceCursorRetention ?? settings.deviceCursorRetention,
      maxChangesHeldForDevice: options.maxChangesHeldForDevice ?? settings.maxChangesHeldForDevice,
      acceptsDeviceSync: settings.acceptsDeviceSync,
    }
  }

  /**
   * Reads the settings that the file holds.
   *
   * @param conn - The connection to read through.
   */
  async read(conn: SQLiteConnection): Promise<void> {
    this.stored = await selectServerSettings(conn)
  }

  /**
   * Stores the settings of the servers in the background when the file lacks them. The record tries again after a
   * failure, and on a node that cannot write it waits for {@link ServerSettingsRecord.noteWrite}.
   */
  keep(): void {
    if (this.stopped) return
    this.awaitFurtherServers()
    if (this.saving !== null) return
    this.awaitsWriter = this.unsaved && this.deps.pruner.access !== 'ready'
    if (this.awaitsWriter || !this.unsaved) return
    this.saving = this.deps
      .detached(() => this.save(work => this.deps.pruner.writeInTurn(work)))
      .then(this.saved, this.failed)
  }

  /** Records that a write ended, which shows that a node that could not write before may be able to now. */
  noteWrite(): void {
    if (this.awaitsWriter) this.keep()
  }

  /** Cancels every later try. */
  stop(): void {
    this.stopped = true
    this.cancelTimer()
  }

  /** Waits for the try under way, if any. */
  async settle(): Promise<void> {
    await this.saving
  }

  /** Stores the settings at once when the file lacks them, for a database that is about to close. */
  async close(): Promise<void> {
    if (this.unsaved) await this.save(work => this.deps.pruner.write(work))
  }

  private get unsaved(): boolean {
    const next = this.deps.servers.settings === null ? null : this.applicable(this.stored)
    return next !== null && !equal(next, this.stored ?? DEFAULT_SERVER_SETTINGS)
  }

  private applicable(
    stored: StoredServerSettings | null,
    settled = this.deps.servers.settlesInMs === 0,
  ): StoredServerSettings | null {
    const { settings } = this.deps.servers
    if (settings === null || stored === null) return settings ?? stored
    const combined = widest(settings, stored)
    return settled ? { ...settings, acceptsDeviceSync: combined.acceptsDeviceSync } : combined
  }

  private async save(transact: RunInTransaction): Promise<boolean> {
    const written: StoredServerSettings[] = []
    await transact(async tx => {
      await lockMetaTable(tx)
      const stored = await selectServerSettings(tx)
      const next = this.applicable(stored)
      if (next === null) return
      if (stored === null || !equal(next, stored)) await upsertServerSettings(tx, next)
      written.push(next)
    })
    const saved = written.at(-1)
    if (saved === undefined) return false
    this.stored = saved
    return true
  }

  private readonly saved = (stored: boolean): void => {
    this.saving = null
    this.retryMs = 0
    this.awaitsWriter = !stored
    if (stored && !this.stopped) this.deps.refresh()
  }

  private readonly failed = (): void => {
    this.saving = null
    this.retryMs = Math.min(LONGEST_RETRY_MS, Math.max(FIRST_RETRY_MS, this.retryMs * 2))
    this.refreshIn(this.retryMs)
  }

  private awaitFurtherServers(): void {
    const { settings, settlesInMs } = this.deps.servers
    if (settings === null || this.stored === null || settlesInMs === 0) return
    const [now, settled] = [this.applicable(this.stored, false), this.applicable(this.stored, true)]
    if (now !== null && settled !== null && !equal(now, settled)) this.refreshIn(settlesInMs)
  }

  private refreshIn(delayMs: number): void {
    const at = performance.now() + delayMs
    if (this.stopped || (this.timer !== null && this.timerAt <= at)) return
    this.cancelTimer()
    this.timerAt = at
    this.timer = startBackgroundTimer(this.wake, delayMs)
  }

  private readonly wake = (): void => {
    this.timer = null
    this.deps.refresh()
  }

  private cancelTimer(): void {
    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null
  }
}

/**
 * Says whether a file that holds expired changes has gone without a server for longer than the default window, which
 * shows that no server is about to start with a longer one. The first call for a file stores the time and returns
 * `false`.
 *
 * @param read - Runs a read of the database.
 * @param transact - Runs the write that stores the time.
 * @returns Whether that time has passed.
 * @internal
 */
export async function goesUnserved(
  read: <T>(read: (conn: SQLiteConnection) => Promise<T>) => Promise<T>,
  transact: RunInTransaction,
): Promise<boolean> {
  const now = Date.now()
  const since = await read(selectUnservedSince)
  if (since !== null && since <= now) return now - since >= DEFAULT_CHANGE_LOG_RETENTION_MS
  await transact(async tx => {
    await lockMetaTable(tx)
    await upsertUnservedSince(tx, now)
  })
  return false
}

function equal(a: StoredServerSettings, b: StoredServerSettings): boolean {
  return (
    Object.is(a.cdcRetention, b.cdcRetention) &&
    Object.is(a.deviceCursorRetention, b.deviceCursorRetention) &&
    Object.is(a.maxChangesHeldForDevice, b.maxChangesHeldForDevice) &&
    a.acceptsDeviceSync === b.acceptsDeviceSync
  )
}
