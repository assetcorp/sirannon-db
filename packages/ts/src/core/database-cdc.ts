import { toError } from './caller-callbacks.js'
import { CdcAwareTransaction } from './cdc/cdc-aware-transaction.js'
import { type ChangeFeed, startChangeFeed } from './cdc/change-feed.js'
import {
  type ChangeLogFollower,
  ChangeLogFollowers,
  pollPageGroupLog,
  rewindToInstalledLog,
} from './cdc/change-log-followers.js'
import type { ChangeLogRetention } from './cdc/change-log-retention.js'
import type { DatabaseChangeSignal } from './cdc/change-signal.js'
import { ChangeTracker } from './cdc/change-tracker.js'
import { ensureCdcEpoch, findCdcEpoch, readCdcEpoch } from './cdc/epoch.js'
import { LocalSchemaChanges } from './cdc/local-schema-changes.js'
import { UnreadableChangeError } from './cdc/logged-row.js'
import { readAtPosition } from './cdc/read-position.js'
import { ResyncNotice } from './cdc/resync-notice.js'
import { type ChangeDispatchObserver, SubscriptionBuilderImpl, SubscriptionManager } from './cdc/subscription.js'
import type { SQLiteConnection } from './driver/types.js'
import { CDCError, ForbiddenSqlError } from './errors.js'
import type { ExecutionDeadline } from './execution-deadline.js'
import { isReservedIdentifier } from './internal-tables.js'
import type { RegisteredReplicationEngines } from './replication-engines.js'
import { selectOrdinaryTableName } from './system-catalog/schema-objects.js'
import { callWithTransaction, type StatementMeter, Transaction } from './transaction.js'
import type { ChangeEvent, SubscriptionBuilder } from './types.js'
import { WriteStamps } from './write-stamps.js'
import { runInSavepoint, runWriterTransaction, type WriterTransactionRunner } from './writer-transaction.js'

type RunExclusive = <T>(op: () => Promise<T>) => Promise<T>

const MAX_CONSECUTIVE_POLL_FAILURES = 10
const RESYNC_MESSAGE =
  'This subscription can hold changes that the replication group lacks, or miss changes that the group holds, so read the table again. The subscription is open and receives every later change'

/**
 * The locks, connections, and settings that a {@link DatabaseCdcController} works through.
 *
 * @internal
 */
export interface DatabaseCdcDeps {
  replicationEngines: RegisteredReplicationEngines
  /** Holds the writer for an operation that can commit a write, and fires the change signal once it ends. */
  runExclusive: RunExclusive
  /**
   * Runs a read of the change log on a reader connection, or on the writer under the lock while the database has no
   * reader or a key change has closed its readers, so that a read never contends with a write for the writer.
   */
  readChangeLog: <T>(read: (conn: SQLiteConnection) => Promise<T>) => Promise<T>
  acquireWriter: () => SQLiteConnection
  signal: DatabaseChangeSignal
  pollInterval: number
  /** Prunes the change log around the changes that this controller's subscriptions have yet to receive. */
  retention: ChangeLogRetention
  openSnapshotConnection: (() => Promise<SQLiteConnection>) | null
  onDispatched?: ChangeDispatchObserver
}

export class DatabaseCdcController {
  readonly stamps: WriteStamps
  readonly schemaChanges = new LocalSchemaChanges(() => this.trackerForSchemaChange())
  private tracker: ChangeTracker | null = null
  private subscriptionManager: SubscriptionManager | null = null
  private liveConnRequest: Promise<SQLiteConnection> | null = null
  private feed: ChangeFeed | null = null
  private feedSettling: Promise<void> | null = null
  private startsWhenFeedSettles = false
  private epochRequest: Promise<string> | null = null
  private readonly followers = new ChangeLogFollowers()
  private installsUnderway = 0
  private pollsAfterInstall = false
  private replaced: { readonly epoch: string | null } | null = null
  private readonly resyncNotice: ResyncNotice
  private readonly liveConnectionListeners = new Set<() => void>()
  private readonly runExclusive: RunExclusive
  private readonly acquireWriter: () => SQLiteConnection
  private readonly openSnapshotConnection: (() => Promise<SQLiteConnection>) | null

  constructor(private readonly deps: DatabaseCdcDeps) {
    this.runExclusive = deps.runExclusive
    this.acquireWriter = deps.acquireWriter
    this.openSnapshotConnection = deps.openSnapshotConnection
    this.stamps = new WriteStamps(deps.acquireWriter, () => deps.retention.recordsChanges())
    deps.retention.hold(() => this.unreadPosition())
    const report = () => this.subscriptionManager?.reportError(new CDCError(RESYNC_MESSAGE))
    this.resyncNotice = new ResyncNotice(deps.replicationEngines, deps.signal, () => this.feed !== null, report)
  }

  /** The signal that fires when this database may hold changes that a change poller has not read yet. */
  get changeSignal(): DatabaseChangeSignal {
    return this.deps.signal
  }

  /** The shortest time between two reads of the change log, in milliseconds. */
  get pollInterval(): number {
    return this.deps.pollInterval
  }

  /** Runs a read of the change log on a connection that leaves the writer free, as {@link DatabaseCdcDeps.readChangeLog} describes. */
  readChangeLog<T>(read: (conn: SQLiteConnection) => Promise<T>): Promise<T> {
    return this.deps.readChangeLog(read)
  }

  /** Polls a tracker, and calls `onMissed` when a page group deletes changes that the tracker has yet to read. */
  pollChangeLog(tracker: ChangeTracker, onMissed: () => void): Promise<ChangeEvent[]> {
    const pageGroup = this.deps.replicationEngines.writes?.maintenance !== undefined
    return this.readChangeLog(conn => (pageGroup ? pollPageGroupLog(tracker, conn, onMissed) : tracker.poll(conn)))
  }

  /** Reports a waiting {@link ResyncNotice} to the subscriptions, because this node serves reads. */
  noteReadsServed(): void {
    this.resyncNotice.deliver()
  }

  resetEpoch() {
    this.epochRequest = null
    this.replanLiveQueries()
  }

  /** Registers a change feed outside this controller that a full copy moves to the end of the log it installs. */
  followChangeLog(follower: ChangeLogFollower): () => void {
    return this.followers.add(follower)
  }

  /** Stops every change feed and waits for the reads under way, ahead of a full copy that replaces the change log. */
  async pauseForInstall(): Promise<void> {
    this.installsUnderway++
    if (this.feed !== null || this.startsWhenFeedSettles) this.pollsAfterInstall = true
    this.stop()
    await this.feedSettling
    await this.followers.pause()
  }

  /**
   * Keeps the epoch of the database that a full copy is about to replace, until
   * {@link DatabaseCdcController.rewindToInstalledLog} compares it with the epoch of the installed database.
   */
  async keepReplacedEpoch(writer: SQLiteConnection): Promise<void> {
    this.replaced ??= { epoch: await findCdcEpoch(writer).catch(() => null) }
  }

  /**
   * Moves every cursor that the installed log cannot continue to its end, so that subscribers receive every later
   * change. {@link DatabaseCdcController.resumeAfterInstall} then tells the subscribers that have to read again.
   */
  async rewindToInstalledLog(writer: SQLiteConnection): Promise<void> {
    const epoch = this.replaced?.epoch ?? null
    const resyncs = this.tracker !== null && (await rewindToInstalledLog(this.tracker, writer, epoch))
    if (resyncs && this.subscriptionManager?.size) this.resyncNotice.require()
    await this.followers.rewindToInstalledLog(writer, epoch)
    this.replaced = null
  }

  /** Lets the change feeds read again once a full copy has installed its log or given up. */
  resumeAfterInstall(): void {
    this.installsUnderway--
    this.followers.resume()
    this.resyncNotice.deliver()
    if (this.installsUnderway > 0 || !this.pollsAfterInstall) return
    this.pollsAfterInstall = false
    this.ensurePolling()
  }

  ensureEpoch(): Promise<string> {
    if (this.deps.replicationEngines.writes?.maintenance) return this.readChangeLog(readCdcEpoch)
    this.epochRequest ??= this.runExclusive(() => ensureCdcEpoch(this.acquireWriter())).catch((err: unknown) => {
      this.epochRequest = null
      throw err
    })
    return this.epochRequest
  }

  async readAtPositionWith<T>(
    read: (conn: SQLiteConnection) => Promise<T>,
  ): Promise<{ value: T; position: string; seq: bigint }> {
    const epoch = await this.ensureEpoch()
    const open = this.openSnapshotConnection

    if (open === null) {
      return this.runExclusive(() => readAtPosition(this.acquireWriter(), epoch, read))
    }

    const conn = await open()
    try {
      return await readAtPosition(conn, epoch, read)
    } finally {
      await conn.close().catch(() => {})
    }
  }

  async liveConnection(): Promise<{ conn: SQLiteConnection; run: RunExclusive }> {
    const open = this.openSnapshotConnection
    if (open === null) {
      return { conn: await this.runExclusive(async () => this.acquireWriter()), run: this.runExclusive }
    }

    this.liveConnRequest ??= open().catch((err: unknown) => {
      this.liveConnRequest = null
      throw err
    })
    return { conn: await this.liveConnRequest, run: op => op() }
  }

  async closeLiveConnection(): Promise<void> {
    const request = this.liveConnRequest
    if (request === null) return
    this.liveConnRequest = null
    await request.then(conn => conn.close()).catch(() => {})
  }

  /**
   * Registers a function that the controller calls when a key change closes the live connection to replace the file,
   * so that each live query plans again on the connection that opens afterwards.
   *
   * @param listener - The function to call.
   * @returns A function that removes the registration.
   */
  onLiveConnectionReplaced(listener: () => void): () => void {
    this.liveConnectionListeners.add(listener)
    return () => {
      this.liveConnectionListeners.delete(listener)
    }
  }

  /**
   * Closes the live connection before a key change replaces the file, after telling every live query to plan again
   * on the connection that the next call opens once the replacement ends. Where live queries read through the
   * pool's writer, {@link DatabaseCdcController.resumeOnReopenedPool} tells them instead, once that writer exists.
   */
  async releaseLiveConnection(): Promise<void> {
    if (this.openSnapshotConnection === null) return
    const request = this.liveConnRequest
    this.liveConnRequest = null
    this.replanLiveQueries()
    if (request !== null) await request.then(conn => conn.close()).catch(() => {})
  }

  /**
   * Starts polling again where polling was on, and has every live query that reads through the pool's writer plan
   * again, after the pool opened its connections to the file that a key change left in place. The key change calls
   * this while it holds the writer, so no live read reaches the closed writer.
   */
  resumeOnReopenedPool(): void {
    if (this.openSnapshotConnection === null) this.replanLiveQueries()
    if (this.feed === null) return
    this.stop()
    this.ensurePolling()
  }

  private replanLiveQueries(): void {
    for (const listener of [...this.liveConnectionListeners]) listener()
  }

  get subscriptions(): SubscriptionManager | null {
    return this.subscriptionManager
  }

  get changeTracker(): ChangeTracker | null {
    return this.tracker
  }

  async watch(table: string): Promise<void> {
    const { tracker } = this.ensure()
    if (this.deps.replicationEngines.writes?.maintenance) {
      await this.readChangeLog(async conn => {
        if (isReservedIdentifier(table)) throw new ForbiddenSqlError(`Table '${table}' is reserved for Sirannon`)
        const stored = await selectOrdinaryTableName(conn, table)
        if (!stored) throw new CDCError(`Table '${table}' does not exist or is not an ordinary table`)
        await tracker.adoptTable(conn, stored)
      })
      this.ensurePolling()
      return
    }
    await this.runExclusive(async () => {
      await tracker.watch(this.acquireWriter(), table)
      await this.stamps.ensure()
    })
    this.ensurePolling()
  }

  private trackerForSchemaChange(): ChangeTracker | null {
    if (this.tracker === null && this.stamps.fileCaptures) this.tracker = new ChangeTracker()
    return this.tracker
  }

  async unwatch(table: string): Promise<void> {
    const tracker = this.tracker
    if (!tracker) return

    await this.runExclusive(() => tracker.unwatch(this.acquireWriter(), table))

    if (tracker.watchedTables.size === 0) {
      this.stop()
    }
  }

  on(table: string): SubscriptionBuilder {
    const { subscriptions } = this.ensure()
    return new SubscriptionBuilderImpl(table, subscriptions)
  }

  async runTransaction<T>(
    writer: SQLiteConnection,
    fn: (tx: Transaction) => Promise<T>,
    meter: StatementMeter | null = null,
    runInTransaction: WriterTransactionRunner = runWriterTransaction,
    deadline: ExecutionDeadline | null = null,
  ): Promise<T> {
    const { schemaChanges, stamps } = this
    if (this.tracker === null && !stamps.active) {
      return Transaction.run(writer, fn, meter, runInTransaction, deadline)
    }
    const joined = runInTransaction === runInSavepoint
    if (!joined) await stamps.prepare('BEGIN')
    return schemaChanges.within(joined, () =>
      runInTransaction(writer, async txConn => {
        await stamps.open(txConn, runInTransaction)
        const tx = new CdcAwareTransaction(txConn, schemaChanges).withMeter(meter).withDeadline(deadline)
        const value = await callWithTransaction<Transaction, T>(tx, fn)
        await stamps.close(txConn, runInTransaction)
        deadline?.remainingMs()
        return value
      }),
    )
  }

  stop(): void {
    this.startsWhenFeedSettles = false
    const feed = this.feed
    if (feed === null) return
    this.feed = null
    feed.stop()
    const settling = feed.settled().then(() => {
      if (this.feedSettling !== settling) return
      this.feedSettling = null
      if (!this.startsWhenFeedSettles) return
      this.startsWhenFeedSettles = false
      this.ensurePolling()
    })
    this.feedSettling = settling
  }

  ensure(): { tracker: ChangeTracker; subscriptions: SubscriptionManager } {
    const tracker = this.tracker ?? new ChangeTracker()
    const subscriptions = this.subscriptionManager ?? new SubscriptionManager(this.deps.onDispatched)
    if (this.subscriptionManager === null) subscriptions.onActivityChange(() => tracker.startSubscribersAfter(null))
    this.tracker = tracker
    this.subscriptionManager = subscriptions
    this.deps.retention.recordsChanges()
    return { tracker, subscriptions }
  }

  private unreadPosition(): bigint | null {
    const { tracker, subscriptionManager, feed } = this
    if (tracker === null || subscriptionManager === null || subscriptionManager.size === 0) return null
    if (feed !== null) return feed.position
    return this.startsWhenFeedSettles || this.pollsAfterInstall ? tracker.cursor : null
  }

  private ensurePolling(): void {
    if (this.feed) return
    if (this.installsUnderway > 0) {
      this.pollsAfterInstall = true
      return
    }
    if (this.feedSettling !== null) {
      this.startsWhenFeedSettles = true
      return
    }
    const tracker = this.tracker
    const manager = this.subscriptionManager
    if (!tracker || !manager) return

    const { retention } = this.deps
    const onMissed = (): void => {
      this.resyncNotice.require()
      this.replanLiveQueries()
    }
    this.feed = startChangeFeed({
      tracker,
      manager,
      signal: this.deps.signal,
      intervalMs: this.deps.pollInterval,
      readChanges: () => this.pollChangeLog(tracker, onMissed).finally(() => this.resyncNotice.deliver()),
      onChangesRead: () => {
        retention.noteWrite()
        retention.noteProgress()
      },
      onFailure: (error, consecutiveFailures) => {
        const skipped = error instanceof UnreadableChangeError
        if (!skipped && consecutiveFailures < MAX_CONSECUTIVE_POLL_FAILURES) return true
        manager.reportError(toError(error))
        if (skipped) this.replanLiveQueries()
        return skipped
      },
    })
  }
}
