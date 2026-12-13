import { AsyncLocalStorage } from 'node:async_hooks'
import { DatabaseNotFoundError, SirannonError } from '../core/errors.js'
import type { Sirannon } from '../core/sirannon.js'
import type { DatabaseOptions } from '../core/types.js'
import { groupMemberIds } from './coordinator/group-rules.js'
import type { ReplicationEngine } from './engine/engine.js'
import { TopologyError } from './errors.js'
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
  /** The minimum number of milliseconds that a group stays open after its last request. */
  idleTimeoutMs: number
  /** Returns a registered group's settings or undefined for an unknown identifier. Accept only identifiers in your catalogue. */
  resolve: (groupId: string) => PooledGroup | undefined
}

interface Entry {
  opening: Promise<ReplicationEngine>
  engine?: ReplicationEngine
  users: number
  idleAt: number
  maintenance?: Promise<void>
  closing: boolean
  backups: boolean
}

function settled(engine: ReplicationEngine): boolean {
  const state = engine.coordinatorState
  const primary = state?.currentPrimary?.nodeId
  if (
    !state ||
    !primary ||
    !engine.running ||
    engine.syncState.phase !== 'ready' ||
    !engine.host?.liveLease ||
    !state.inSyncNodeIds.includes(engine.nodeId) ||
    engine.database.rowExpiryEnabled ||
    engine.backgroundWrites ||
    engine.inSync.restartProof ||
    engine.inSync.pendingAdmissions.size
  )
    return false
  if (primary !== engine.nodeId) return !engine.config.transport.peers().has(primary)
  return (
    engine.coordinatorAuthority &&
    groupMemberIds(state).every(
      id =>
        id === primary ||
        (state.inSyncNodeIds.includes(id) && (engine.peerTracker.connectionAckedSeq(id) ?? -1n) >= engine.lastLocalSeq),
    )
  )
}

/**
 * Keeps a bounded set of replicated files open on a node. Start a pool on each voter with the same group IDs.
 * Give the pool exclusive use of those files and access them through {@link ReplicationPool.withDatabase}.
 *
 * @public
 */
export class ReplicationPool {
  private readonly entries = new Map<string, Entry>()
  private readonly context = new AsyncLocalStorage<string>()
  private readonly node: ReplicationNode
  private timer?: ReturnType<typeof setInterval>
  private disconnect?: () => void
  private starting?: Promise<void>
  private stopping?: Promise<void>
  private readonly options: ReplicationPoolOptions

  constructor(options: ReplicationPoolOptions) {
    for (const value of [options.maxOpen, options.idleTimeoutMs])
      if (!Number.isSafeInteger(value) || value <= 0) throw new RangeError('The pool limits must be positive integers')
    this.options = { ...options }
    this.node = options.node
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
        this.disconnect = this.node.acceptGroups(id => this.activate(id))
        this.timer = setInterval(() => this.sweep(), Math.min(250, this.options.idleTimeoutMs))
        this.timer.unref()
      })
      .catch(error => {
        this.starting = undefined
        throw error
      })
    return this.starting
  }

  /** Returns the number of groups that hold a place in the pool. */
  get size(): number {
    return this.entries.size
  }

  /**
   * Keeps a group open until the callback settles. The engine starts with the same readiness rules as {@link ReplicationNode.attach}.
   * Finish every operation before returning from the callback.
   *
   * @param groupId - The registered group to open.
   * @param work - The operations to perform on this group.
   * @returns The result of the callback.
   * @throws A SirannonError with code WRITE_OVERLOADED when every place in the pool is in use.
   */
  async withDatabase<T>(groupId: string, work: (engine: ReplicationEngine) => Promise<T>): Promise<T> {
    await this.start()
    for (;;) {
      if (this.stopping) throw new TopologyError('The replication pool has closed')
      const current = this.entries.get(groupId)
      if ((!current?.engine || current.closing) && this.context.getStore() !== undefined)
        throw new TopologyError('A pool callback cannot wait for another group to open or close')
      const entry = current ?? this.admit(groupId)
      if (!entry) throw new DatabaseNotFoundError(groupId)
      if (entry.closing) {
        await entry.maintenance
        continue
      }
      entry.users++
      try {
        const engine = await entry.opening
        this.node.connectGroup(groupId)
        return await work(engine)
      } finally {
        entry.users--
        entry.idleAt = performance.now() + this.options.idleTimeoutMs
      }
    }
  }

  private activate(id: string): void {
    if (this.stopping || this.entries.has(id) || this.size >= this.options.maxOpen) return
    try {
      void this.admit(id)?.opening.catch(error => this.report(error))
    } catch (error) {
      this.report(error)
    }
  }

  private admit(id: string): Entry | undefined {
    if (this.size >= this.options.maxOpen)
      throw new SirannonError('The replication pool has reached its open group limit', 'WRITE_OVERLOADED')
    if (typeof id !== 'string' || !id.trim() || Buffer.byteLength(id) > 1024)
      throw new TopologyError('The group ID must contain between 1 and 1024 bytes')
    const group = this.context.run(id, this.options.resolve, id)
    if (this.stopping) throw new TopologyError('The replication pool has closed')
    if (!group) return
    if (typeof group.path !== 'string' || group.path === ':memory:' || !group.path || group.path.startsWith('file:'))
      throw new TopologyError('A pooled group requires a persistent file')
    const entry: Entry = {
      users: 0,
      idleAt: Infinity,
      closing: false,
      backups: group.options?.backups !== undefined,
      opening: Promise.resolve()
        .then(() => this.context.run(id, () => this.open(id, group)))
        .then(engine => {
          entry.engine = engine
          entry.idleAt = performance.now() + this.options.idleTimeoutMs
          return engine
        })
        .catch(error => {
          this.entries.delete(id)
          throw error
        }),
    }
    this.entries.set(id, entry)
    return entry
  }

  private async open(id: string, group: PooledGroup): Promise<ReplicationEngine> {
    const db = await this.options.registry.open(id, group.path, { ...group.options, replicated: true })
    try {
      return await this.node.attach(db, { ...group.replication, groupId: id })
    } catch (error) {
      await db.close()
      throw error
    }
  }

  private sweep(): void {
    const now = performance.now()
    for (const [id, entry] of this.entries) {
      const engine = entry.engine
      if (!engine || entry.maintenance) continue
      if (entry.users || engine.coordinatorState?.currentPrimary?.nodeId === engine.nodeId) this.node.connectGroup(id)
      if (entry.users || now < entry.idleAt || !settled(engine)) continue
      entry.maintenance = this.context
        .run(id, () => this.release(id, entry, engine))
        .catch(error => this.report(error))
        .finally(() => {
          entry.maintenance = undefined
        })
    }
  }

  private async release(id: string, entry: Entry, engine: ReplicationEngine): Promise<void> {
    const idleAt = entry.idleAt
    if (entry.backups && !(await engine.database.backupSettled())) {
      if (entry.users || idleAt !== entry.idleAt) return
      try {
        await engine.database.captureBackupChanges()
        if (!(await engine.database.backupSettled())) {
          entry.idleAt = performance.now() + this.options.idleTimeoutMs
          return
        }
      } catch (error) {
        entry.idleAt = performance.now() + this.options.idleTimeoutMs
        throw error
      }
    }
    if (entry.users || idleAt !== entry.idleAt || !settled(engine)) return
    entry.closing = true
    await this.close(id, engine)
  }

  private async close(id: string, engine: ReplicationEngine): Promise<void> {
    try {
      await engine.database.close()
    } finally {
      this.entries.delete(id)
    }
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
    for (const entry of this.entries.values())
      if (entry.users) return Promise.reject(new TopologyError('Stop the pool after its callers finish'))
    this.stopping = this.shutdown()
    return this.stopping
  }

  private async shutdown(): Promise<void> {
    await this.starting
    this.disconnect?.()
    clearInterval(this.timer)
    const results = await Promise.allSettled(
      Array.from(this.entries, async ([id, entry]) => {
        await entry.maintenance
        const engine = await entry.opening
        if (this.entries.has(id)) await this.context.run(id, () => this.close(id, engine))
      }),
    )
    for (const result of results) if (result.status === 'rejected') throw result.reason
  }
}
