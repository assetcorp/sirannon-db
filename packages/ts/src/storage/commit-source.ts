import { randomBytes } from 'node:crypto'
import { setTimeout as delay } from 'node:timers/promises'
import type { SQLiteConnection } from '../core/driver/types.js'
import { CHANGES_TABLE, PAGE_COMMITS_TABLE } from '../core/internal-tables.js'
import type { StorageHost } from '../core/storage/engine.js'
import { StorageError } from '../core/storage/errors.js'
import { selectMaxAssignedChangeSeq, selectTableExists } from '../core/system-catalog/index.js'
import { selectPageCommit, selectPageCommitRowids } from '../core/system-catalog/page-commits-table.js'
import type { LogGuard } from './log-guard.js'
import type { NativePages } from './native-pages.js'
import type { CommitListener } from './root-pins.js'
import type { CommitPosition, FixedCommit } from './uploader.js'

const FIRST_WAIT_MS = 25
const LONGEST_WAIT_MS = 1_000
const LONGEST_PIN_MS = 5_000

async function pageCount(conn: SQLiteConnection): Promise<number> {
  const row = await (await conn.prepare('PRAGMA page_count')).get<{ page_count: number | bigint }>()
  return Number(row?.page_count ?? 0)
}

/**
 * Returns the commit that a connection reads. A database with page replication records an ID for each commit, and any
 * other database gets a random one.
 *
 * @param conn - The writer while the caller holds it, or a reader inside a transaction.
 * @returns The commit and the number of pages.
 * @internal
 */
export async function readCommitPosition(conn: SQLiteConnection): Promise<CommitPosition> {
  const pages = await pageCount(conn)
  if (pages > 0 && (await selectTableExists(conn, PAGE_COMMITS_TABLE))) {
    const commit = await selectPageCommit(conn)
    if (commit) {
      const order = (await selectPageCommitRowids(conn, [commit.commitId])).get(commit.commitId) ?? 0n
      return { ...commit, order, pages }
    }
  }
  const logged = pages > 0 && (await selectTableExists(conn, CHANGES_TABLE))
  return {
    commitId: randomBytes(16).toString('hex'),
    sequence: logged ? BigInt(await selectMaxAssignedChangeSeq(conn)) : 0n,
    order: 0n,
    pages,
  }
}

async function copyLog(writer: SQLiteConnection): Promise<boolean> {
  const row = await (await writer.prepare('PRAGMA wal_checkpoint(PASSIVE)')).get<
    Record<'busy' | 'log' | 'checkpointed', number | bigint>
  >()
  return row !== undefined && Number(row.busy) === 0 && Number(row.log) === Number(row.checkpointed)
}

/**
 * Keeps SQLite from changing the database file while an upload reads it.
 *
 * @internal
 */
export class CheckpointHold {
  private held: { free: Promise<void>; release: () => void } | null = null

  constructor(private readonly native: NativePages) {}

  /**
   * Fixes the file at the commit that it holds.
   *
   * @param position - Returns that commit.
   * @returns The commit, or `null` while SQLite copies the write-ahead log into the file.
   */
  async take(position: () => Promise<CommitPosition>): Promise<FixedCommit | null> {
    if (!this.native.holdCheckpoints()) return null
    let release = () => {}
    const free = new Promise<void>(resolve => {
      release = resolve
    })
    this.held = { free, release }
    try {
      return { ...(await position()), release: async () => this.release() }
    } catch (err) {
      this.release()
      throw err
    }
  }

  private release(): void {
    const { held } = this
    if (held === null) return
    this.held = null
    this.native.releaseCheckpoints()
    held.release()
  }

  /** Whether SQLite can change the file. */
  get isFree(): boolean {
    return this.held === null
  }

  /** Resolves once SQLite can change the file. */
  async free(): Promise<void> {
    while (this.held !== null) await this.held.free
  }
}

/**
 * Reports that this node cannot fix a commit for an upload, while the object store can work without a fault.
 *
 * @internal
 */
export class CommitUnavailable extends StorageError {
  constructor(message: string, cause?: unknown) {
    super(message, 'STORAGE_UNAVAILABLE', cause)
  }
}

/**
 * Waits before the next try to fix a commit.
 *
 * @param milliseconds - The time to wait.
 * @param signal - Ends the wait.
 * @throws A {@link CommitUnavailable} once the signal aborts.
 * @internal
 */
export async function pauseBeforeRetry(milliseconds: number, signal: AbortSignal): Promise<void> {
  try {
    await delay(milliseconds, undefined, { signal })
  } catch (err) {
    throw new CommitUnavailable(
      'An older read keeps the newest writes out of the upload, so Sirannon will upload them later',
      err,
    )
  }
}

/**
 * Chooses the commit that an upload describes, and keeps the database file at that commit while the upload reads it.
 * Writes proceed in the write-ahead log during that time.
 *
 * @internal
 */
export class CommitSource {
  constructor(
    private readonly native: NativePages,
    private readonly hold: CheckpointHold,
    private readonly host: StorageHost,
    private readonly guard: LogGuard | null,
  ) {}

  /**
   * Copies the write-ahead log into the file and keeps the file at the newest commit in it.
   *
   * @param signal - Ends the wait for older reads, which keep SQLite from copying the whole log.
   * @param atCommit - Receives the writer at that commit, before another write can commit.
   * @returns The commit, which the caller releases.
   */
  async fix(signal: AbortSignal, atCommit: CommitListener = async () => {}): Promise<FixedCommit> {
    while (this.guard !== null) {
      await this.guard.prepare()
      const fixed = await this.fixAtGuard(this.guard, signal, atCommit)
      if (fixed) return fixed
      await pauseBeforeRetry(FIRST_WAIT_MS, signal)
    }
    const newest = await this.host.withWriter(async writer => {
      if (!(await copyLog(writer))) return null
      return this.hold.take(async () => {
        await atCommit(writer)
        return readCommitPosition(writer)
      })
    })
    return newest ?? this.fixBehindOlderReads(signal, atCommit)
  }

  private async fixAtGuard(
    guard: LogGuard,
    signal: AbortSignal,
    atCommit: CommitListener,
  ): Promise<FixedCommit | null> {
    const started = await this.host.withWriter(async writer => {
      await atCommit(writer)
      const position = await readCommitPosition(writer)
      const { logFrames, logFramesCopied } = this.native.status()
      const turn = logFrames > logFramesCopied ? await guard.advance() : null
      const isCopied = turn === null || (await copyLog(writer))
      return { position, frames: logFrames, turn, fixed: isCopied ? await this.hold.take(async () => position) : null }
    })
    if (started.fixed || started.turn === null) return started.fixed
    const deadline = performance.now() + LONGEST_PIN_MS
    for (let wait = FIRST_WAIT_MS; performance.now() < deadline; wait = Math.min(wait * 2, LONGEST_WAIT_MS)) {
      await pauseBeforeRetry(wait, signal)
      const next = await this.host.withWriter(async writer => {
        if (guard.turn !== started.turn) return { hasMoved: true, fixed: null }
        await copyLog(writer)
        const isCopied = this.native.status().logFramesCopied >= started.frames
        return { hasMoved: false, fixed: isCopied ? await this.hold.take(async () => started.position) : null }
      })
      if (next.fixed || next.hasMoved) return next.fixed
    }
    return null
  }

  private async fixBehindOlderReads(signal: AbortSignal, atCommit: CommitListener): Promise<FixedCommit> {
    const reader = await this.host.openReader()
    try {
      for (;;) {
        const fixed = await this.fixAtReader(reader, signal, atCommit)
        if (fixed) return fixed
      }
    } finally {
      await reader.close().catch(() => undefined)
    }
  }

  private async fixAtReader(
    reader: SQLiteConnection,
    signal: AbortSignal,
    atCommit: CommitListener,
  ): Promise<FixedCommit | null> {
    const pinned = await this.host.withWriter(async writer => {
      await atCommit(writer)
      await reader.exec('BEGIN')
      return { position: await readCommitPosition(reader), frames: this.native.status().logFrames }
    })
    try {
      const deadline = performance.now() + LONGEST_PIN_MS
      for (let wait = FIRST_WAIT_MS; ; wait = Math.min(wait * 2, LONGEST_WAIT_MS)) {
        if (this.native.status().logFramesCopied >= pinned.frames) {
          const fixed = await this.hold.take(async () => pinned.position)
          if (fixed) return fixed
        }
        if (performance.now() > deadline) return null
        await pauseBeforeRetry(wait, signal)
        await this.host.withWriter(copyLog)
      }
    } finally {
      await reader.exec('COMMIT')
    }
  }
}
