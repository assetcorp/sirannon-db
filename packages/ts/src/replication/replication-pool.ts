import { AsyncLocalStorage } from 'node:async_hooks'
import type { Database } from '../core/database.js'
import { DatabaseNotFoundError, SirannonError } from '../core/errors.js'
import type { Sirannon } from '../core/sirannon.js'
import type { DatabaseOptions } from '../core/types.js'
import { isGroupMember } from './coordinator/group-rules.js'
import type { ReplicationGroupState } from './coordinator/types.js'
import type { ReplicationEngine } from './engine/engine.js'
import { TopologyError } from './errors.js'
import { GroupRecovery } from './node/group-recovery.js'
import type { IdleGroup } from './node/idle-group.js'
import { IdlePromotions, type OpenGroup } from './node/idle-promotions.js'
import type { NodeSession } from './node/node-session.js'
import { type PoolEntry as Entry, PoolSchedule } from './node/pool-schedule.js'
import type { ReplicationGroupConfig, ReplicationNode } from './node.js'

/** Describes the local file and replication settings for one registered group.
 * @public
 */
export interface PooledGroup {
  /** The path of the file that this voter holds for the group. */
  path: string
  /** The settings that the registry applies each time it opens the file. */
  options?: DatabaseOptions
  /** The role and membership to request when the group first opens. */
  replication: Omit<ReplicationGroupConfig, 'groupId'>
}

/** Sets the limit on active groups and supplies their local configuration.
 * @public
 */
export interface ReplicationPoolOptions {
  /** The node that hosts the pool. */
  node: ReplicationNode
  /** The registry that opens the files for this pool. */
  registry: Sirannon
  /** The most groups that may open, serve requests, or close at once. */
  maxOpen: number
  /** The idle time in milliseconds before the pool closes a group. A full pool can close an idle group earlier. */
  idleTimeoutMs: number
  /** Returns a registered group's settings or undefined for an unknown identifier. Accept only identifiers in your catalogue. */
  resolve: (groupId: string) => PooledGroup | undefined | Promise<PooledGroup | undefined>
  /** Limits how many places a returning voter may use to recover groups before their next request. Defaults to zero. */
  maxRecovering?: number
}

/**
 * Keeps a bounded set of replicated files open on a node. Start a pool on each voter with the same group IDs.
 * Give the pool exclusive use of those files and access them through {@link ReplicationPool.withDatabase}.
 *
 * @public
 */
export class ReplicationPool {
  private readonly entries = new Map<string, Entry>()
  private readonly waiting = new Map<string, Entry>()
  private readonly idle = new Map<string, IdleGroup>()
  private promotions?: IdlePromotions
  private session?: NodeSession
  private readonly recovery = new GroupRecovery()
  private readonly context = new AsyncLocalStorage<string>()
  private readonly node: ReplicationNode
  private readonly schedule: PoolSchedule
  private disconnect?: () => void
  private starting?: Promise<void>
  private stopping?: Promise<void>
  private readonly options: ReplicationPoolOptions

  constructor(options: ReplicationPoolOptions) {
    for (const value of [options.maxOpen, options.idleTimeoutMs])
      if (!Number.isSafeInteger(value) || value <= 0) throw new RangeError('The pool limits must be positive integers')
    const recovering = options.maxRecovering ?? 0
    if (!Number.isSafeInteger(recovering) || recovering < 0 || recovering > options.maxOpen)
      throw new RangeError('maxRecovering must be a whole number between zero and maxOpen')
    this.options = { ...options }
    this.node = options.node
    this.schedule = new PoolSchedule(
      this.options,
      this.entries,
      this.context,
      (id, engine, idle, claim) => this.close(id, engine, idle, claim),
      error => this.report(error),
    )
  }

  /**
   * Starts the node and accepts requests for registered groups from their peers.
   *
   * @returns A promise that resolves when the pool accepts requests.
   */
  start(): Promise<void> {
    if (this.stopping) return Promise.reject(new TopologyError('The replication pool has closed'))
    this.starting ??= this.node
      .start()
      .then(() => {
        const { session, disconnect } = this.node.acceptGroups(id => this.activate(id))
        this.session = session
        void session.clearStopping().catch(error => this.report(error))
        this.promotions = new IdlePromotions(
          this.options,
          session,
          this.idle,
          this.context,
          this.entries,
          this.waiting,
          (id, opened) => this.activate(id, false, opened),
          error => this.report(error),
        )
        session.peerLost = (id, peer) => {
          const entry = this.entries.get(id)
          if (entry?.engine?.coordinatorState?.currentPrimary?.nodeId === peer) this.schedule.used(id, entry)
        }
        this.disconnect = disconnect
        session.poolChanged = id => (id === undefined ? this.fill() : this.schedule.changed(id))
        session.needsGroup = id => this.schedule.needsGroup(id)
        this.fill()
      })
      .catch(error => {
        this.starting = undefined
        throw error
      })
    return this.starting
  }

  /** Returns the number of groups that hold a place in the pool. */
  get size(): number {
    return this.entries.size + (this.promotions?.size ?? 0)
  }

  /** Returns the registry that owns the pool's files. */
  get registry(): Sirannon {
    return this.options.registry
  }

  /**
   * Returns the last group state that the node observed, even while the file is closed.
   * Use it to route requests. The engine checks authority again before it writes.
   *
   * @param groupId - The group to look up.
   * @returns A snapshot or undefined when the session is unavailable or the node does not host the group.
   */
  groupState(groupId: string): ReplicationGroupState | undefined {
    const records = this.session?.records
    const state = records?.groups.get(groupId)
    if (
      !this.session?.liveLease ||
      this.stopping ||
      !records ||
      !state ||
      state.retiredToClusterId !== undefined ||
      !isGroupMember(state, this.node.options.nodeId)
    )
      return
    return structuredClone(records.effective(state))
  }

  /**
   * Keeps a group open until the callback settles. The engine starts with the same readiness rules as {@link ReplicationNode.attach}.
   * Finish every operation before returning from the callback.
   *
   * @param groupId - The registered group to open.
   * @param work - The operations to perform with the engine and its database.
   * @returns The result of the callback.
   * @throws A SirannonError with code WRITE_OVERLOADED when the pool is full and cannot safely close a group.
   */
  async withDatabase<T>(
    groupId: string,
    work: (engine: ReplicationEngine, database: Database) => Promise<T>,
  ): Promise<T> {
    const lease = await this.acquire(groupId)
    try {
      return await work(lease.engine, lease.database)
    } finally {
      lease.release()
    }
  }

  /**
   * Keeps a group open until the caller releases it. Use this for a connection that spans several requests.
   * Call release once the connection closes and its last operation finishes.
   *
   * @param groupId - The registered group to open.
   * @returns The engine, its database, and a release function that has no effect after the first call.
   */
  async acquire(groupId: string): Promise<{ engine: ReplicationEngine; database: Database; release(): void }> {
    await this.start()
    for (;;) {
      if (this.stopping) throw new TopologyError('The replication pool has closed')
      const current = this.entries.get(groupId) ?? this.waiting.get(groupId)
      if ((!current?.engine || current.closing) && this.context.getStore() !== undefined)
        throw new TopologyError('A pool callback cannot wait for another group to open or close')
      const recording = this.promotions?.recording(groupId)
      if (recording) {
        await recording
        continue
      }
      const entry = current ?? this.admit(groupId)
      if (entry.closing) {
        await entry.maintenance
        continue
      }
      entry.users++
      let held = true
      const release = () => {
        if (!held) return
        held = false
        entry.users--
        if (!entry.users) this.schedule.used(groupId, entry)
      }
      try {
        const engine = await entry.opening
        if (engine.database.closed) {
          release()
          await engine.database.close()
          continue
        }
        this.node.connectGroup(groupId)
        return { engine, database: engine.database, release }
      } catch (error) {
        release()
        throw error
      }
    }
  }

  private activate(id: string, recovery = false, opened?: OpenGroup): boolean {
    if (this.stopping || this.entries.has(id) || this.waiting.has(id)) return false
    if (!opened && this.promotions?.recording(id)) return false
    if (this.size >= this.options.maxOpen && (recovery || (!opened && this.waiting.size >= this.options.maxOpen)))
      return false
    try {
      const entry = this.admit(id, opened)
      if (recovery) this.recovery.active.add(id)
      void entry.opening.catch(error => {
        if (error instanceof DatabaseNotFoundError) return
        if (error instanceof SirannonError && error.code === 'WRITE_OVERLOADED') return
        this.report(error)
      })
      return true
    } catch (error) {
      this.report(error)
      return false
    }
  }

  private admit(id: string, opened?: OpenGroup): Entry {
    const full = !opened && this.size >= this.options.maxOpen
    if (typeof id !== 'string' || !id.trim() || Buffer.byteLength(id) > 1024)
      throw new TopologyError('The group ID must contain between 1 and 1024 bytes')
    const entry: Entry = {
      users: 0,
      idleAt: Infinity,
      lastUse: 0,
      closing: false,
      backups: false,
      opening: Promise.resolve()
        .then(() => this.context.run(id, () => this.open(id, entry, opened)))
        .then(engine => {
          entry.engine = engine
          this.schedule.used(id, entry)
          this.schedule.changed(id)
          return engine
        })
        .catch(error => {
          this.remove(id, entry)
          throw error
        }),
    }
    if (full) this.waiting.set(id, entry)
    else this.entries.set(id, entry)
    return entry
  }

  private async open(id: string, entry: Entry, opened?: OpenGroup): Promise<ReplicationEngine> {
    const group = opened?.group ?? (await this.options.resolve(id))
    if (!group) throw new DatabaseNotFoundError(id)
    if (typeof group.path !== 'string' || group.path === ':memory:' || !group.path || group.path.startsWith('file:'))
      throw new TopologyError('A pooled group requires a persistent file')
    if (this.waiting.has(id)) {
      await this.schedule.makeRoom(id, () => {
        if (this.entries.get(id) === entry) return true
        if (this.stopping || this.size >= this.options.maxOpen) return false
        this.waiting.delete(id)
        this.entries.set(id, entry)
        return true
      })
    }
    entry.backups = group.options?.backups !== undefined
    const idle = this.idle.get(id)
    const resume = opened || (await idle?.unchanged(group.path))
    const db = opened?.db ?? (await this.options.registry.open(id, group.path, { ...group.options, replicated: true }))
    try {
      if (resume && idle) {
        await idle.recordPromotion(db, () => this.session?.records?.groups.get(id))
        idle.resume(db)
      }
      const engine = await this.node.attach(db, { ...group.replication, groupId: id })
      this.idle.delete(id)
      const state = engine.coordinatorState
      if (state && idle?.displaced(state, engine.nodeId, this.session?.liveLease ?? null)) entry.displaced = idle
      db.addCloseListener(() => {
        if (!entry.closing && this.entries.get(id) === entry) {
          this.remove(id, entry)
        }
      })
      return engine
    } catch (error) {
      await db.close()
      throw error
    }
  }

  private remove(id: string, entry: Entry): void {
    this.schedule.cancel(entry)
    this.waiting.delete(id)
    this.entries.delete(id)
    this.recovery.active.delete(id)
    if (!this.stopping) setImmediate(() => this.fill())
  }

  private fill(): void {
    if (this.stopping) return
    this.promotions?.pump()
    this.recovery.fill(
      this.session,
      this.options,
      () => this.size,
      id => this.activate(id, true),
    )
  }

  private async close(id: string, engine: ReplicationEngine, idle?: IdleGroup, claim?: () => boolean): Promise<void> {
    await engine.database.close()
    const entry = this.entries.get(id)
    if (idle && (entry?.displaced === idle || (await idle.remember()))) this.idle.set(id, idle)
    if (entry) this.remove(id, entry)
    claim?.()
    if (idle) this.promotions?.changed(id)
  }

  private report(error: unknown): void {
    try {
      this.node.options.onError?.(error instanceof Error ? error : new Error(String(error)))
    } catch {}
  }

  /**
   * Closes the pool's groups after their callers have finished. Close the node and registry separately.
   *
   * @returns A promise that resolves after every file closes.
   */
  stop(): Promise<void> {
    if (this.context.getStore() !== undefined)
      return Promise.reject(new TopologyError('Stop the pool outside its callbacks'))
    if (this.stopping) return this.stopping
    for (const entry of [...this.entries.values(), ...this.waiting.values()])
      if (entry.users) return Promise.reject(new TopologyError('Stop the pool after its callers finish'))
    this.stopping = this.shutdown()
    return this.stopping
  }

  private async shutdown(): Promise<void> {
    await this.starting
    if (this.session) {
      this.session.peerLost = undefined
      this.session.poolChanged = undefined
      this.session.needsGroup = undefined
    }
    this.disconnect?.()
    this.schedule.stop()
    this.recovery.clear()
    await Promise.allSettled(Array.from(this.waiting.values(), entry => entry.opening))
    const results = await Promise.allSettled(
      Array.from(this.entries, async ([id, entry]) => {
        await entry.maintenance
        const engine = await entry.opening
        if (this.entries.has(id)) await this.context.run(id, () => this.close(id, engine))
      }),
    )
    await this.session?.markStopping(true).catch(error => this.report(error))
    await this.promotions?.stop()
    this.session = undefined
    this.idle.clear()
    for (const result of results) if (result.status === 'rejected') throw result.reason
  }
}
