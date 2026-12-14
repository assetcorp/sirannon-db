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

/** Records promotions without starting the replication streams for every idle database.
 * @internal
 */
export class IdlePromotions {
  private readonly pending = new Set<string>()
  private active?: { id: string; done: Promise<void>; wake: AbortController }
  private stopped = false

  constructor(
    private readonly options: ReplicationPoolOptions,
    private readonly session: NodeSession,
    private readonly idle: Map<string, IdleGroup>,
    private readonly context: AsyncLocalStorage<string>,
    private readonly entries: ReadonlyMap<string, unknown>,
    private readonly attach: (id: string, opened: OpenGroup) => boolean,
    private readonly report: (error: unknown) => void,
  ) {
    session.idleChanged = id => {
      if (id !== undefined) this.changed(id)
      else for (const group of idle.keys()) this.changed(group)
    }
  }

  get size(): number {
    return this.active && !this.entries.has(this.active.id) ? 1 : 0
  }

  recording(id: string): Promise<void> | undefined {
    if (this.active?.id !== id) return
    this.active.wake.abort()
    return this.active.done
  }

  changed(id: string): void {
    const idle = this.idle.get(id)
    const state = this.session.records?.groups.get(id)
    const nodeId = this.options.node.options.nodeId
    if (!idle?.observe(state?.groupId === id ? state : undefined, nodeId, this.session.liveLease)) {
      this.pending.delete(id)
      return
    }
    this.pending.add(id)
    this.pump()
  }

  pump(): void {
    if (this.stopped || this.active || this.entries.size >= this.options.maxOpen) return
    for (const id of this.pending) {
      this.pending.delete(id)
      const idle = this.idle.get(id)
      if (!idle || this.entries.has(id)) continue
      const done = Promise.resolve()
        .then(() => this.context.run(id, () => this.record(id, idle)))
        .catch(this.report)
        .finally(() => {
          this.active = undefined
          setImmediate(() => this.pump())
        })
      this.active = { id, done, wake: new AbortController() }
      return
    }
  }

  private async record(id: string, idle: IdleGroup): Promise<void> {
    const group = await this.options.resolve(id)
    if (!group || !(await idle.unchanged(group.path))) return
    const db = await this.options.registry.open(id, group.path, { ...group.options, replicated: true })
    let attached = false
    try {
      await idle.recordPromotion(db, () => this.session.records?.groups.get(id))
      if (group.options?.backups) await this.capture(db, id)
      if (this.active?.wake.signal.aborted && !this.stopped) {
        attached = this.attach(id, { db, group })
        if (attached) return
      }
    } finally {
      if (!attached) await db.close()
    }
    if (!(await idle.remember())) this.idle.delete(id)
  }

  private async capture(db: Database, id: string): Promise<void> {
    this.session.backups.share(db, id)
    const signal = this.active?.wake.signal
    while (signal && !signal.aborted && !this.stopped) {
      try {
        await db.captureBackupChanges()
        if (await db.backupSettled()) return
      } catch (error) {
        this.report(error)
      }
      await delay(Math.min(this.options.idleTimeoutMs, 2147483647), undefined, { signal }).catch(error => {
        if (!signal.aborted) throw error
      })
    }
  }

  async stop(): Promise<void> {
    this.stopped = true
    this.active?.wake.abort()
    this.session.idleChanged = undefined
    await this.active?.done
    for (const id of this.pending) {
      const idle = this.idle.get(id)
      if (idle) await this.context.run(id, () => this.record(id, idle)).catch(this.report)
    }
    this.pending.clear()
  }
}
