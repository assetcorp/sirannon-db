import type { ReplicationEngine } from '../engine/engine.js'
import type { ReplicationPoolOptions } from '../replication-pool.js'
import { IdleGroup } from './idle-group.js'

const MAX_TIMER_DELAY_MS = 2_147_483_647
const OFFER_RETRY_MS = 250

export interface PoolEntry {
  opening: Promise<ReplicationEngine>
  engine?: ReplicationEngine
  users: number
  idleAt: number
  maintenance?: Promise<void>
  closing: boolean
  backups: boolean
  deadline?: ReturnType<typeof setTimeout>
  reconnect?: ReturnType<typeof setTimeout>
  stopRecheck?: () => void
}

export class PoolSchedule {
  private stopped = false

  constructor(
    private readonly options: ReplicationPoolOptions,
    private readonly entries: ReadonlyMap<string, PoolEntry>,
    private readonly release: (id: string, entry: PoolEntry, engine: ReplicationEngine) => void,
  ) {}

  used(id: string, entry: PoolEntry): void {
    entry.stopRecheck?.()
    entry.stopRecheck = undefined
    entry.idleAt = performance.now() + this.options.idleTimeoutMs
    this.arm(id, entry)
  }

  capacityMessage(): string {
    const counts = { busy: 0, waiting: 0, settling: 0, changing: this.options.maxOpen - this.entries.size }
    const now = performance.now()
    for (const entry of this.entries.values()) {
      if (entry.users) counts.busy++
      else if (!entry.engine || entry.closing) counts.changing++
      else if (entry.idleAt > now) counts.waiting++
      else counts.settling++
    }
    return (
      `The replication pool has reached its open group limit of ${this.options.maxOpen} ` +
      `(${counts.busy} with callers, ${counts.waiting} waiting for an idle deadline, ` +
      `${counts.settling} awaiting safe release, ${counts.changing} opening, closing, or recording a promotion)`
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
      const state = engine.coordinatorState
      if (
        entry.users ||
        state?.currentPrimary?.nodeId === engine.nodeId ||
        !state?.inSyncNodeIds.includes(engine.nodeId)
      )
        this.options.node.connectGroup(id)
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
    const idle = !entry.users && !entry.maintenance && !entry.closing && !engine.database.rowExpiryEnabled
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
    if (settled) this.release(id, entry, engine)
    else if (idle && !due) this.arm(id, entry)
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
