import type { AsyncLocalStorage } from 'node:async_hooks'
import { setTimeout as delay } from 'node:timers/promises'
import type { Database } from '../../core/database.js'
import type { PooledGroup, ReplicationPoolOptions } from '../replication-pool.js'
import type { IdleGroup } from './idle-group.js'
import type { NodeSession } from './node-session.js'

export interface OpenGroup {
  db: Database
  group: PooledGroup
}

const PROMOTION_RETRY_MS = 1000
const MAX_TIMER_DELAY_MS = 2147483647

/** Records promotions without starting the replication streams for every idle database.
 * @internal
 */
export class IdlePromotions {
  private readonly pending = new Set<string>()
  private readonly active = new Map<string, { done: Promise<void>; wake: AbortController }>()
  private readonly retries = new Set<string>()
  private retryTimer?: ReturnType<typeof setTimeout>
  private capturesPausedUntil = 0
  private stopped = false

  constructor(
    private readonly options: ReplicationPoolOptions,
    private readonly session: NodeSession,
    private readonly idle: Map<string, IdleGroup>,
    private readonly context: AsyncLocalStorage<string>,
    private readonly entries: ReadonlyMap<string, unknown>,
    private readonly waiting: ReadonlyMap<string, unknown>,
    private readonly attach: (id: string, opened?: OpenGroup) => boolean,
    private readonly report: (error: unknown) => void,
  ) {
    session.idleChanged = id => {
      if (id !== undefined) this.changed(id)
      else for (const group of idle.keys()) this.changed(group)
    }
  }

  get size(): number {
    let count = 0
    for (const id of this.active.keys()) if (!this.entries.has(id)) count++
    return count
  }

  recording(id: string): Promise<void> | undefined {
    const work = this.active.get(id)
    work?.wake.abort()
    return work?.done
  }

  changed(id: string): void {
    if (this.stopped) return
    const idle = this.idle.get(id)
    const state = this.session.records?.groups.get(id)
    const nodeId = this.options.node.options.nodeId
    if (state && idle?.displaced(state, nodeId, this.session.liveLease)) {
      if (!this.retries.has(id)) {
        this.attach(id)
        this.retry(id)
      }
      return
    }
    if (!idle?.observe(state?.groupId === id ? state : undefined, nodeId, this.session.liveLease)) {
      this.pending.delete(id)
      this.retries.delete(id)
      return
    }
    if (this.retries.has(id)) return
    this.pending.add(id)
    this.pump()
  }

  pump(): void {
    if (this.stopped) return
    for (const id of this.pending) {
      if (this.active.size > this.session.backups.capacity || this.entries.size + this.size >= this.options.maxOpen)
        return
      if (this.active.has(id) || this.waiting.has(id)) continue
      this.pending.delete(id)
      const idle = this.idle.get(id)
      if (!idle || this.entries.has(id)) continue
      const wake = new AbortController()
      const done = Promise.resolve()
        .then(() => this.context.run(id, () => this.record(id, idle, wake.signal)))
        .catch(error => {
          if (!this.stopped && this.idle.get(id) === idle) this.retry(id)
          this.report(error)
        })
        .finally(() => {
          this.active.delete(id)
          if (!this.stopped) setImmediate(() => this.session.poolChanged?.())
        })
      this.active.set(id, { done, wake })
    }
  }

  private retry(id: string): void {
    this.pending.delete(id)
    this.retries.add(id)
    if (this.retryTimer) return
    this.retryTimer = setTimeout(() => {
      this.retryTimer = undefined
      for (const group of [...this.retries]) {
        this.retries.delete(group)
        this.changed(group)
      }
    }, PROMOTION_RETRY_MS)
    this.retryTimer.unref()
  }

  private async record(id: string, idle: IdleGroup, signal?: AbortSignal): Promise<void> {
    const group = await this.options.resolve(id)
    if (!group || !(await idle.unchanged(group.path))) return
    const db = await this.options.registry.open(id, group.path, { ...group.options, replicated: true })
    let attached = false
    try {
      await idle.recordPromotion(db, () => this.session.records?.groups.get(id))
      if (group.options?.backups) {
        this.session.backups.share(db, id)
        if (signal && !signal.aborted && Date.now() >= this.capturesPausedUntil) {
          const wake = new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }))
          await Promise.race([this.capture(db, signal), wake])
        }
      }
      if (signal?.aborted && !this.stopped) {
        attached = this.attach(id, { db, group })
      }
    } finally {
      if (!attached) {
        await db.close()
        if (!(await idle.remember())) this.idle.delete(id)
      }
    }
  }

  private get captureRetryMs(): number {
    return Math.min(this.options.idleTimeoutMs, MAX_TIMER_DELAY_MS)
  }

  private async capture(db: Database, signal: AbortSignal): Promise<void> {
    while (!signal.aborted) {
      try {
        await db.captureBackupChanges()
        if (signal.aborted || (await db.backupSettled())) return
      } catch (error) {
        this.capturesPausedUntil = Date.now() + this.captureRetryMs
        this.report(error)
        return
      }
      if (signal.aborted) return
      await delay(this.captureRetryMs, undefined, { signal }).catch(error => {
        if (!signal.aborted) throw error
      })
    }
  }

  async stop(): Promise<void> {
    this.stopped = true
    clearTimeout(this.retryTimer)
    for (const id of this.retries) {
      const state = this.session.records?.groups.get(id)
      if (state?.currentPrimary?.nodeId === this.options.node.options.nodeId) this.pending.add(id)
    }
    this.retries.clear()
    for (const work of this.active.values()) work.wake.abort()
    this.session.idleChanged = undefined
    await Promise.all(Array.from(this.active.values(), work => work.done))
    for (const id of this.pending) {
      const idle = this.idle.get(id)
      if (idle) await this.context.run(id, () => this.record(id, idle)).catch(this.report)
    }
    this.pending.clear()
  }
}
