import { startBackgroundTimer } from '../../cdc/change-log-pacing.js'
import type { ChangeLogPruner } from '../../cdc/change-log-pruner.js'
import type { SQLiteConnection } from '../../driver/types.js'
import { EARLIER_COLUMN_VERSIONS_TABLE, PAGE_COMMITS_TABLE } from '../../internal-tables.js'
import type { RegisteredReplicationEngines } from '../../replication-engines.js'
import {
  dropEarlierVersions,
  renameEarlierVersions,
  selectTableExists,
  selectVersionLayout,
} from '../../system-catalog/index.js'
import { CompactColumnVersions } from './compact-column-versions.js'

const FIRST_BATCH_ENTRIES = 256
const LARGEST_BATCH_ENTRIES = 16_384
const SHORT_BATCH_MS = 5
const TARGET_BATCH_MS = 10
const LONG_BATCH_MS = 20
const SHORTEST_RETRY_MS = 1_000
const LONGEST_RETRY_MS = 60_000
const FAILURES_BEFORE_REPORT = 5

/**
 * The connections and engines that a {@link ColumnVersionConversion} works through.
 *
 * @internal
 */
export interface ColumnVersionConversionDeps {
  engines: RegisteredReplicationEngines
  /** Writes in short transactions that take turns with the other background work of the process. */
  pruner: ChangeLogPruner
  /** Runs a read on a connection that leaves the writer free. */
  readChangeLog: <T>(read: (conn: SQLiteConnection) => Promise<T>) => Promise<T>
  /** Runs a call outside the write that the caller may hold. */
  detached: <T>(op: () => T) => T
  /** Receives the error of the fifth batch in a row to fail. */
  onFailing: (error: unknown) => void
}

/**
 * Sizes the batches of a conversion, so that each one works for about 10 ms.
 *
 * @internal
 */
export class ConversionBatches {
  private entries = FIRST_BATCH_ENTRIES

  /**
   * Converts the next rows from one entry for each column to one version for each row. The first call also moves the
   * earlier table to another name, and the call that finds that table empty drops it.
   *
   * @param tx - The connection of the write transaction.
   * @returns `true` while rows can remain, and `false` once the database holds only row versions.
   */
  async convertNext(tx: SQLiteConnection): Promise<boolean> {
    const { compact, earlier } = await selectVersionLayout(tx)
    if (earlier === null) return false
    if (!compact) await renameEarlierVersions(tx)
    const entries = this.entries
    const startedAt = performance.now()
    if (!(await new CompactColumnVersions(tx, EARLIER_COLUMN_VERSIONS_TABLE).convertNextRows(entries))) {
      await dropEarlierVersions(tx)
      return false
    }
    const elapsedMs = performance.now() - startedAt
    if (elapsedMs > LONG_BATCH_MS) this.entries = Math.max(1, Math.floor((entries * TARGET_BATCH_MS) / elapsedMs))
    else if (elapsedMs < SHORT_BATCH_MS) this.entries = Math.min(LARGEST_BATCH_ENTRIES, entries * 2)
    return true
  }
}

/**
 * Converts the column versions that an earlier release recorded in one open database, in short transactions between the
 * application's writes.
 *
 * The file of a page replication group stays as it is until its group reaches feature level 7, and only the group's
 * primary converts it. {@link ColumnVersionConversion.recheck} starts the conversion on a node that becomes that primary.
 * While a node cannot write for another reason, the conversion tries again after a wait that doubles from one second to
 * one minute.
 *
 * @internal
 */
export class ColumnVersionConversion {
  private readonly batches = new ConversionBatches()
  private needed = false
  private stopped = false
  private retryMs = SHORTEST_RETRY_MS
  private failures = 0
  private timer: ReturnType<typeof setTimeout> | null = null
  private running: Promise<void> | null = null

  constructor(private readonly deps: ColumnVersionConversionDeps) {}

  /**
   * Finds out whether a database that has just opened holds versions to convert.
   *
   * @param conn - The writer connection.
   */
  async open(conn: SQLiteConnection): Promise<void> {
    try {
      this.needed = (await selectVersionLayout(conn)).earlier !== null
    } catch {
      this.needed = true
    }
    this.check()
  }

  /** Starts the conversion if the database needs one and this node can write it. */
  check(): void {
    if (this.stopped || !this.needed || this.awaitsGroup || this.timer !== null || this.running !== null) return
    this.retryMs = SHORTEST_RETRY_MS
    this.wait(SHORTEST_RETRY_MS)
  }

  /** Reads the layout again, because this node has become able to write row versions for its group. */
  recheck(): void {
    this.needed = true
    this.check()
  }

  /** Ends the conversion after the batch under way. */
  stop(): void {
    this.stopped = true
    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null
  }

  /** Waits for the batch under way, if any. */
  async settle(): Promise<void> {
    await this.running
  }

  private get awaitsGroup(): boolean {
    const { writes } = this.deps.engines
    return writes !== undefined && !writes.changeLog.keepsRowVersions()
  }

  private wait(delayMs: number): void {
    this.timer = startBackgroundTimer(this.wake, delayMs)
  }

  private readonly wake = (): void => {
    this.timer = null
    if (this.stopped || this.awaitsGroup) return
    const { access } = this.deps.pruner
    if (access === 'never') return
    if (access === 'later') {
      this.retry()
      return
    }
    this.running = this.deps
      .detached(() => this.convert())
      .finally(() => {
        this.running = null
      })
  }

  private retry(): void {
    if (this.stopped) return
    this.wait(this.retryMs)
    this.retryMs = Math.min(LONGEST_RETRY_MS, this.retryMs * 2)
  }

  private async convert(): Promise<void> {
    try {
      if (!(await this.deps.readChangeLog(conn => this.holdsEarlierVersions(conn)))) return
      let more = true
      while (more && !this.stopped) {
        let written = false
        await this.deps.pruner.writeInTurn(async tx => {
          if (this.awaitsGroup || (await this.belongsToStoppedGroup(tx))) return
          more = await this.batches.convertNext(tx)
          written = true
        })
        if (!written) {
          this.retry()
          return
        }
        this.failures = 0
        this.retryMs = SHORTEST_RETRY_MS
      }
      if (!more) this.needed = false
    } catch (error) {
      this.failures++
      if (this.failures === FAILURES_BEFORE_REPORT && !this.stopped) this.deps.onFailing(error)
      this.retry()
    }
  }

  private async holdsEarlierVersions(conn: SQLiteConnection): Promise<boolean> {
    if (await this.belongsToStoppedGroup(conn)) return false
    this.needed = (await selectVersionLayout(conn)).earlier !== null
    return this.needed
  }

  private async belongsToStoppedGroup(conn: SQLiteConnection): Promise<boolean> {
    return !this.deps.engines.registered && (await selectTableExists(conn, PAGE_COMMITS_TABLE))
  }
}
