import type { AsyncLocalStorage } from 'node:async_hooks'
import { setTimeout as delay } from 'node:timers/promises'
import type { Database } from '../../core/database.js'
import { SirannonError } from '../../core/errors.js'
import { CommitUnavailable } from '../../core/storage/errors.js'
import type { UploadPlan } from '../../core/storage/group.js'
import type { ReplicationPoolOptions } from '../pool-types.js'
import type { NodeSession } from './node-session.js'

const MOST_UPLOADS_AT_ONCE = 8
const POOL_PLACES_PER_UPLOAD = 8
const CHECK_INTERVAL_MS = 250
const FIRST_RETRY_DELAY_MS = 1_000
const LONGEST_RETRY_DELAY_MS = 60_000
const ROLE_RETRY_MS = 250
const LONGEST_ROLE_WAIT_MS = 10_000

interface WaitingUpload {
  dueAt: number
  onlyOnPrimary: boolean
}

function retryDelay(failures: number): number {
  return failures === 0 ? 0 : Math.min(FIRST_RETRY_DELAY_MS * 2 ** (failures - 1), LONGEST_RETRY_DELAY_MS)
}

async function uploadOnceAssigned(database: Database): Promise<void> {
  const lastTryAt = performance.now() + LONGEST_ROLE_WAIT_MS
  for (;;) {
    try {
      return await database.uploadToStorage()
    } catch (error) {
      if (!(error instanceof CommitUnavailable) || performance.now() >= lastTryAt) throw error
    }
    await delay(ROLE_RETRY_MS)
  }
}

/**
 * Uploads the writes of stored groups that close before the object store holds every write. Each upload opens its group
 * again, because the primary proves its authority before it writes to the store.
 *
 * @internal
 */
export class IdleUploads {
  private readonly waiting = new Map<string, WaitingUpload>()
  private readonly failures = new Map<string, number>()
  private readonly active = new Map<string, Promise<void>>()
  private failuresInTurn = 0
  private pausedUntil = 0
  private timer?: ReturnType<typeof setTimeout>
  private stopped = false

  /**
   * @param options - The options of the pool.
   * @param session - The session of the node, which has the newest state of every group.
   * @param context - Marks the callbacks of the pool, which an upload runs outside of.
   * @param withGroup - Opens a group for a callback, and lets the pool close it once the callback settles.
   * @param report - Receives the failure of an upload.
   */
  constructor(
    private readonly options: ReplicationPoolOptions,
    private readonly session: NodeSession,
    private readonly context: AsyncLocalStorage<string>,
    private readonly withGroup: (id: string, work: (database: Database) => Promise<void>) => Promise<void>,
    private readonly report: (error: unknown) => void,
  ) {}

  /**
   * Uploads the writes that wait in an open group, when its options ask for an upload before a close.
   *
   * @param database - The database of the group.
   */
  async finish(database: Database): Promise<void> {
    if (!database.groupStorage.member?.uploadPlan?.beforeClose) return
    await database.uploadToStorage().catch(this.report)
  }

  /**
   * Plans an upload for the writes that wait on disk when a group closes. Call it before the close.
   *
   * @param id - The group.
   * @param database - The database of the group.
   */
  noteClose(id: string, database: Database): void {
    const plan = database.closed ? null : (database.groupStorage.member?.uploadPlan ?? null)
    if (plan === null) this.forget(id)
    else this.wait(id, plan)
  }

  /**
   * Leaves the uploads of a group to its open database.
   *
   * @param id - The group.
   */
  noteOpen(id: string): void {
    this.waiting.delete(id)
  }

  private forget(id: string): void {
    this.waiting.delete(id)
    this.failures.delete(id)
  }

  private wait(id: string, { delayMs, onlyOnPrimary }: Pick<UploadPlan, 'delayMs' | 'onlyOnPrimary'>): void {
    const pause = Math.max(delayMs, retryDelay(this.failures.get(id) ?? 0))
    this.waiting.set(id, { dueAt: performance.now() + pause, onlyOnPrimary })
    this.arm()
  }

  private arm(): void {
    if (this.stopped || this.timer || !this.waiting.size) return
    this.timer = this.context.exit(() =>
      setTimeout(() => {
        this.timer = undefined
        this.startDue()
        this.arm()
      }, CHECK_INTERVAL_MS),
    )
    this.timer.unref()
  }

  private get places(): number {
    if (performance.now() < this.pausedUntil) return 0
    const share = Math.floor(this.options.maxOpen / POOL_PLACES_PER_UPLOAD)
    return Math.max(1, Math.min(MOST_UPLOADS_AT_ONCE, share)) - this.active.size
  }

  private startDue(): void {
    const now = performance.now()
    for (const [id, upload] of this.waiting) {
      if (this.places <= 0) return
      if (upload.dueAt > now || this.active.has(id)) continue
      const primary = this.session.records?.groups.get(id)?.currentPrimary?.nodeId
      if (upload.onlyOnPrimary && primary === undefined) continue
      this.waiting.delete(id)
      if (upload.onlyOnPrimary && primary !== this.options.node.options.nodeId) this.failures.delete(id)
      else this.start(id, upload)
    }
  }

  private start(id: string, { onlyOnPrimary }: WaitingUpload): void {
    const upload = this.withGroup(id, uploadOnceAssigned)
      .then(() => {
        this.failures.delete(id)
        this.failuresInTurn = 0
      })
      .catch(error => {
        if (this.stopped) return
        this.failuresInTurn++
        this.pausedUntil = performance.now() + retryDelay(this.failuresInTurn)
        this.failures.set(id, (this.failures.get(id) ?? 0) + 1)
        if (!this.waiting.has(id)) this.wait(id, { delayMs: 0, onlyOnPrimary })
        if (!(error instanceof SirannonError && error.code === 'WRITE_OVERLOADED')) this.report(error)
      })
      .finally(() => this.active.delete(id))
    this.active.set(id, upload)
  }

  /**
   * Returns how many callers of a group are uploads of this class.
   *
   * @param id - The group.
   */
  callersOf(id: string): number {
    return this.active.has(id) ? 1 : 0
  }

  /** Starts no other upload, and leaves the waiting writes on disk for the next open of each group. */
  async stop(): Promise<void> {
    this.stopped = true
    clearTimeout(this.timer)
    this.waiting.clear()
    await Promise.all(this.active.values())
  }
}
