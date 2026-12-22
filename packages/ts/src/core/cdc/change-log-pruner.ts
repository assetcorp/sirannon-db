import type { SQLiteConnection } from '../driver/types.js'
import type { RegisteredReplicationEngines, ReplicatedWrites } from '../replication-engines.js'
import { pruneOldestChanges } from './change-log-batch.js'
import { ChangeLogHolds } from './change-log-holds.js'
import { BackgroundPauses, reserveTurn } from './change-log-pacing.js'
import type { ChangeRetentionPolicy } from './server-retention.js'
import { unreplicatedChangeLog } from './unreplicated-change-log.js'

const FIRST_BATCH_CHANGES = 32
const LARGEST_BATCH_CHANGES = 10_000
const SHORT_BATCH_MS = 5
const TARGET_BATCH_MS = 10
const LONG_BATCH_MS = 20

/**
 * The locks, connections, and engines that a {@link ChangeLogPruner} works through.
 *
 * @internal
 */
export interface ChangeLogPrunerDeps {
  engines: RegisteredReplicationEngines
  /** Whether the database accepts writes only once a replication engine registers. */
  replicated: boolean
  acquireWriter: () => SQLiteConnection
  /** Holds the database's writer without firing the change signal. */
  runWithoutChangeSignal: <T>(op: () => Promise<T>) => Promise<T>
}

interface BatchOutcome {
  elapsedMs: number
  deletingMs: number
  deleted: number
  more: boolean
}

/**
 * Deletes the expired changes of one database in short transactions, so that a write never waits long for a prune,
 * however many changes the log holds.
 *
 * Each batch deletes as many changes as the batches before it deleted in about 10 ms. The batches of every database in
 * the process take turns, and each one is followed by a pause of at least the time that it took, commit included, so
 * that a slow disk leaves the application about half of the time too.
 *
 * @internal
 */
export class ChangeLogPruner {
  /** The bounds of the readers in this process that have yet to read part of the log. */
  readonly holds = new ChangeLogHolds()
  private readonly unreplicated = unreplicatedChangeLog(Date.now() / 1000)
  private readonly pauses = new BackgroundPauses()
  private batchChanges = FIRST_BATCH_CHANGES
  private expectedMs = SHORT_BATCH_MS
  private underway: Promise<void> | null = null
  private stopped = false

  constructor(private readonly deps: ChangeLogPrunerDeps) {}

  /**
   * Says whether this node can prune the log now: `ready` when it can, `later` when it has to wait for its replication
   * engine or for an operation that replaces the file, and `never` until an engine registers.
   */
  get access(): 'ready' | 'later' | 'never' {
    const { engines, replicated } = this.deps
    if (engines.replacing) return 'later'
    if (engines.registered) return engines.writes?.changeLog.ready() === true ? 'ready' : 'later'
    return replicated ? 'never' : 'ready'
  }

  /**
   * Deletes every expired change that nothing holds, one batch at a time.
   *
   * @param policy - The retention policy.
   * @returns The number of changes deleted.
   */
  async prune(policy: ChangeRetentionPolicy): Promise<number> {
    let deleted = 0
    for (let first = true; !this.stopped; first = false) {
      const turn = reserveTurn(this.expectedMs)
      let outcome: BatchOutcome | null = null
      try {
        await this.pauses.wait(turn.waitMs)
        if (this.stopped) break
        outcome = await this.runBatch(policy, first)
      } finally {
        turn.finished(outcome?.elapsedMs ?? 0)
      }
      deleted += outcome.deleted
      if (!outcome.more) break
    }
    return deleted
  }

  /**
   * Deletes expired changes without waiting for a turn, for a database that is about to close.
   *
   * @param policy - The retention policy.
   * @param budgetMs - How long to go on starting batches, in milliseconds.
   */
  async pruneBeforeClose(policy: ChangeRetentionPolicy, budgetMs: number): Promise<void> {
    const deadline = performance.now() + budgetMs
    let outcome = await this.runBatch(policy, true)
    while (outcome.more && performance.now() < deadline) outcome = await this.runBatch(policy, false)
  }

  /**
   * Writes to an internal table in a transaction once the background work of the process leaves a turn free.
   *
   * @param work - The writes, which the pruner leaves out when it stops first or when this node cannot write.
   */
  async writeInTurn(work: (tx: SQLiteConnection) => Promise<void>): Promise<void> {
    const turn = reserveTurn(SHORT_BATCH_MS)
    let elapsedMs = 0
    try {
      await this.pauses.wait(turn.waitMs)
      if (this.stopped) return
      let startedAt = Number.POSITIVE_INFINITY
      await this.write(tx => {
        startedAt = performance.now()
        return work(tx)
      })
      elapsedMs = Math.max(0, performance.now() - startedAt)
    } finally {
      turn.finished(elapsedMs)
    }
  }

  /**
   * Writes to an internal table in a transaction without waiting for a turn.
   *
   * @param work - The writes, which the pruner leaves out when this node cannot write.
   */
  write(work: (tx: SQLiteConnection) => Promise<void>): Promise<void> {
    const { writes } = this.deps.engines
    return this.transact(writes, async tx => {
      if (this.access === 'ready' && this.deps.engines.writes === writes) await work(tx)
    })
  }

  /** Waits for the batch that is deleting changes now, if any, which may have read the bounds before the caller changed one. */
  async settle(): Promise<void> {
    await this.underway
  }

  /** Ends {@link ChangeLogPruner.prune} after the batch under way. */
  stop(): void {
    this.stopped = true
    this.pauses.end()
  }

  private async runBatch(policy: ChangeRetentionPolicy, dropsCursors: boolean): Promise<BatchOutcome> {
    const { writes } = this.deps.engines
    const limit = this.batchChanges
    const outcome: BatchOutcome = { elapsedMs: 0, deletingMs: 0, deleted: 0, more: false }
    let settled = (): void => {}
    let startedAt = Number.POSITIVE_INFINITY
    const work = async (tx: SQLiteConnection): Promise<void> => {
      if (this.access !== 'ready' || this.deps.engines.writes !== writes) return
      this.underway = new Promise(resolve => {
        settled = resolve
      })
      startedAt = performance.now()
      const { deleted, deletingMs, finished } = await pruneOldestChanges(tx, {
        policy,
        holds: this.holds,
        guard: writes?.changeLog ?? this.unreplicated,
        limit,
        dropsCursors,
      })
      outcome.deletingMs = deletingMs
      outcome.deleted = deleted
      outcome.more = !finished
    }
    try {
      await this.transact(writes, work)
      outcome.elapsedMs = Math.max(0, performance.now() - startedAt)
    } finally {
      this.underway = null
      settled()
    }
    this.resizeBatch(outcome, limit)
    return outcome
  }

  private transact(writes: ReplicatedWrites | undefined, work: (tx: SQLiteConnection) => Promise<void>): Promise<void> {
    const maintenance = writes?.maintenance
    if (maintenance) return maintenance(work)
    const write = writes?.changeLog.write
    if (write) return write(work)
    return this.deps.runWithoutChangeSignal(() => this.deps.acquireWriter().transaction(work))
  }

  private resizeBatch({ elapsedMs, deletingMs, deleted }: BatchOutcome, limit: number): void {
    if (deleted === 0) return
    this.expectedMs = elapsedMs
    if (deletingMs > LONG_BATCH_MS) {
      this.batchChanges = Math.max(1, Math.floor((limit * TARGET_BATCH_MS) / deletingMs))
      return
    }
    if (deletingMs < SHORT_BATCH_MS && deleted >= limit) {
      this.batchChanges = Math.min(LARGEST_BATCH_CHANGES, limit * 2)
    }
  }
}
