import type { AsyncLocalStorage } from 'node:async_hooks'
import { SirannonError } from '../../core/errors.js'
import type { ReplicationEngine } from '../engine/engine.js'
import type { ReplicationPoolOptions } from '../replication-pool.js'
import { IdleGroup } from './idle-group.js'

const MAX_TIMER_DELAY_MS = 2_147_483_647
const OFFER_RETRY_MS = 250

export interface PoolEntry {
  opening: Promise<ReplicationEngine>
  previous?: IdleGroup
  engine?: ReplicationEngine
  users: number
  idleAt: number
  lastUse: number
  maintenance?: Promise<void>
  closing: boolean
  backups: boolean
  deadline?: ReturnType<typeof setTimeout>
  reconnect?: ReturnType<typeof setTimeout>
  stopRecheck?: () => void
}

export class PoolSchedule {
  private stopped = false
  private uses = 0

  constructor(
    private readonly options: ReplicationPoolOptions,
    private readonly entries: Map<string, PoolEntry>,
    private readonly context: AsyncLocalStorage<string>,
    private readonly close: (
      id: string,
      engine: ReplicationEngine,
      idle: IdleGroup,
      claim?: () => boolean,
    ) => Promise<void>,
    private readonly report: (error: unknown) => void,
  ) {}

  used(id: string, entry: PoolEntry): void {
    if (this.entries.get(id) !== entry) return
    this.entries.delete(id)
    this.entries.set(id, entry)
    entry.stopRecheck?.()
    entry.stopRecheck = undefined
    entry.lastUse = ++this.uses
    entry.idleAt = performance.now() + this.options.idleTimeoutMs
    this.arm(id, entry)
  }

  async makeRoom(requested: string, claim: () => boolean): Promise<void> {
    if (claim()) return
    const started = this.uses
    for (const [id, entry] of this.entries) {
      if (this.stopped || entry.lastUse > started) break
      const engine = entry.engine
      if (!this.available(entry) || !engine) continue
      const displaced = id > requested ? entry.previous : undefined
      if (!IdleGroup.settled(engine) && !this.canPause(engine, displaced)) continue
      await this.maintain(id, entry, engine, claim, displaced)
      if (claim()) return
    }
    throw this.overloaded()
  }

  private available(entry: PoolEntry): boolean {
    return !!entry.engine && !entry.engine.database.closed && !entry.users && !entry.closing && !entry.maintenance
  }

  private canPause(engine: ReplicationEngine, idle?: IdleGroup): boolean {
    const state = engine.coordinatorState
    const primary = state?.currentPrimary?.nodeId
    return (
      !!idle &&
      !!state &&
      !!primary &&
      engine.running &&
      !engine.backgroundWrites &&
      !engine.database.rowExpiryEnabled &&
      !engine.config.transport.peers().has(primary) &&
      idle.displaced(state, engine.nodeId, engine.host?.liveLease ?? null)
    )
  }

  private overloaded(): SirannonError {
    let busy = 0
    let changing = this.options.maxOpen - this.entries.size
    let expiry = 0
    let connected = 0
    let settling = 0
    for (const entry of this.entries.values()) {
      const engine = entry.engine
      const primary = engine?.coordinatorState?.currentPrimary?.nodeId
      if (entry.users) busy++
      else if (!engine || !this.available(entry)) changing++
      else if (engine.database.rowExpiryEnabled) expiry++
      else if (primary && primary !== engine.nodeId && engine.config.transport.peers().has(primary)) connected++
      else settling++
    }
    return new SirannonError(
      `The replication pool has reached its open group limit of ${this.options.maxOpen} ` +
        `(${busy} with callers, ${expiry} with row expiry, ${connected} replicas connected to their primary, ` +
        `${settling} waiting for a lease, replication, or backup, ` +
        `${changing} opening, closing, capturing a backup, or recording a promotion)`,
      'WRITE_OVERLOADED',
    )
  }

  needsGroup(id: string): boolean {
    const entry = this.entries.get(id)
    if (!entry) return true
    if (this.stopped || entry.closing) return false
    const engine = entry.engine
    const state = engine?.coordinatorState
    return (
      !engine ||
      !!entry.users ||
      engine.syncState.phase !== 'ready' ||
      state?.currentPrimary?.nodeId === engine.nodeId ||
      !state?.inSyncNodeIds.includes(engine.nodeId)
    )
  }

  changed(id: string): void {
    const entry = this.entries.get(id)
    if (this.stopped || !entry || entry.closing || entry.reconnect) return
    const delay = Math.min(OFFER_RETRY_MS, this.options.idleTimeoutMs)
    entry.reconnect = setTimeout(() => {
      entry.reconnect = undefined
      const engine = entry.engine
      if (!engine || entry.closing) return
      if (this.needsGroup(id)) this.options.node.connectGroup(id)
      if (!entry.deadline && !entry.users && !entry.maintenance) this.check(id, entry, engine)
    }, delay)
    entry.reconnect.unref()
  }

  arm(id: string, entry: PoolEntry): void {
    if (this.stopped || entry.deadline || entry.users || entry.maintenance || this.entries.get(id) !== entry) return
    const engine = entry.engine
    if (!engine || engine.database.rowExpiryEnabled) return
    const remaining = entry.idleAt - performance.now()
    if (remaining <= 0) {
      entry.stopRecheck ??= engine.host?.schedule.add(() => this.check(id, entry, engine))
      return
    }
    const delay = Math.min(MAX_TIMER_DELAY_MS, Math.ceil(remaining))
    entry.deadline = setTimeout(() => {
      entry.deadline = undefined
      this.check(id, entry, engine)
    }, delay)
    entry.deadline.unref()
  }

  private check(id: string, entry: PoolEntry, engine: ReplicationEngine): void {
    const idle = this.available(entry) && !engine.database.rowExpiryEnabled
    const due = idle && performance.now() >= entry.idleAt
    const settled = due && IdleGroup.settled(engine)
    if (due && !settled && engine.running && engine.host?.liveLease) {
      const state = engine.coordinatorState
      const primary = state?.currentPrimary?.nodeId
      if (
        primary &&
        state?.inSyncNodeIds.includes(engine.nodeId) &&
        (primary === engine.nodeId || !engine.config.transport.peers().has(primary))
      ) {
        this.arm(id, entry)
        return
      }
    }
    entry.stopRecheck?.()
    entry.stopRecheck = undefined
    if (settled) void this.maintain(id, entry, engine)
    else if (idle && !due) this.arm(id, entry)
  }

  private maintain(
    id: string,
    entry: PoolEntry,
    engine: ReplicationEngine,
    claim?: () => boolean,
    displaced?: IdleGroup,
  ): Promise<void> {
    entry.maintenance = this.context
      .run(id, () => this.release(id, entry, engine, claim, displaced))
      .catch(this.report)
      .finally(() => {
        entry.maintenance = undefined
        this.arm(id, entry)
      })
    return entry.maintenance
  }

  private async release(
    id: string,
    entry: PoolEntry,
    engine: ReplicationEngine,
    claim?: () => boolean,
    displaced?: IdleGroup,
  ): Promise<void> {
    const state = engine.coordinatorState
    if (!state) return
    const lease = engine.host?.liveLease
    const lastUse = entry.lastUse
    const seq = engine.lastLocalSeq
    const unchanged = () =>
      !this.stopped &&
      this.entries.get(id) === entry &&
      !entry.users &&
      lastUse === entry.lastUse &&
      lease === engine.host?.liveLease &&
      seq === engine.lastLocalSeq &&
      state.storeId === engine.coordinatorState?.storeId &&
      state.primaryTerm === engine.coordinatorState.primaryTerm &&
      state.currentPrimary?.nodeId === engine.coordinatorState.currentPrimary?.nodeId &&
      (IdleGroup.settled(engine) || this.canPause(engine, displaced))
    if (entry.backups) {
      try {
        if (!(await engine.database.backupSettled())) {
          if (!unchanged()) return
          const capture = await engine.database.captureBackupChanges()
          if (capture?.kind === 'full' && unchanged()) await engine.database.captureBackupChanges()
          if (!(await engine.database.backupSettled())) {
            entry.idleAt = performance.now() + this.options.idleTimeoutMs
            return
          }
        }
      } catch (error) {
        entry.idleAt = performance.now() + this.options.idleTimeoutMs
        throw error
      }
    }
    if (!unchanged() || claim?.()) return
    entry.closing = true
    try {
      const idle = displaced && this.canPause(engine, displaced) ? displaced : new IdleGroup(engine, state)
      await this.close(id, engine, idle, claim)
    } finally {
      entry.closing = false
    }
  }

  cancel(entry: PoolEntry): void {
    entry.stopRecheck?.()
    clearTimeout(entry.deadline)
    clearTimeout(entry.reconnect)
  }

  stop(): void {
    this.stopped = true
    for (const entry of this.entries.values()) this.cancel(entry)
  }
}
