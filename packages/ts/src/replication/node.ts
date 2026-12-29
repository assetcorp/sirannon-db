import type { Database } from '../core/database.js'
import type { SQLiteDriver } from '../core/driver/types.js'
import { maxChangeBytes } from '../core/sync/change-bytes.js'
import type { NodeHealthState } from '../core/types.js'
import { DEFAULT_MAX_PENDING_WRITES, DEFAULT_RETRY_AFTER_MS } from '../core/worker/config.js'
import { WriteGate } from '../core/worker/gate.js'
import type { NodeTransport } from '../transport/grpc/node-transport.js'
import { toClusterStatusInfo } from './cluster-status.js'
import { isGroupMember } from './coordinator/group-rules.js'
import {
  DEFAULT_COORDINATOR_SESSION_TTL_MS,
  DEFAULT_MAX_CONCURRENT_SYNCS,
  DEFAULT_MAX_PENDING_BATCHES,
} from './engine/constants.js'
import { ReplicationEngine } from './engine/engine.js'
import { activeTransaction } from './engine/transaction-context.js'
import { TopologyError } from './errors.js'
import { BackupLimit } from './node/backup-limit.js'
import { controllerIsIncompatible } from './node/controller-compatibility.js'
import { NodeSession } from './node/node-session.js'
import type { ReplicationGroupConfig, ReplicationNodeOptions } from './node/options.js'
import { pooledWriter } from './node/pooled-writer.js'
import { assertHostsPages, nodeRegistration, settleFeatureLevel } from './node/registration.js'
import { PrimaryReplicaTopology } from './topology/primary-replica.js'

export type { ReplicationGroupConfig, ReplicationNodeOptions } from './node/options.js'

const GROUPS_PER_SHUTDOWN_BATCH = 64

function positive(value: number, label: string): number {
  if (!Number.isSafeInteger(value) || value < 1) throw new RangeError(`${label} must be a positive integer`)
  return value
}
function boundedId(id: string, label: string): void {
  if (typeof id !== 'string' || !id.trim() || Buffer.byteLength(id) > 1024)
    throw new TopologyError(`${label} must contain between 1 and 1024 bytes`)
}

/**
 * Hosts replicated databases on one coordinator session and one gRPC listener.
 *
 * @public
 */
export class ReplicationNode {
  private readonly groups = new Map<string, ReplicationEngine>()
  private readonly byDatabase = new Map<string, ReplicationEngine>()
  private readonly attaching = new Map<string, Promise<ReplicationEngine>>()
  private readonly openingDatabases = new Set<string>()
  private readonly closeListeners = new WeakMap<ReplicationEngine, () => void>()
  private session?: NodeSession
  private network?: NodeTransport
  private starting?: Promise<void>
  private stopping?: Promise<void>
  private closed = false
  private readonly backups: BackupLimit
  private readonly maxPendingWrites: number
  /**
   * Holds the settings for this machine's coordinator and transport.
   *
   * @public
   */
  readonly options: ReplicationNodeOptions
  constructor(options: ReplicationNodeOptions) {
    this.options = options
    boundedId(options.nodeId, 'nodeId')
    boundedId(options.clusterId, 'clusterId')
    maxChangeBytes(options.maxChangeBytes)
    positive(options.maxConcurrentSyncs ?? DEFAULT_MAX_CONCURRENT_SYNCS, 'maxConcurrentSyncs')
    this.maxPendingWrites = positive(
      options.maxPendingWrites === undefined ? DEFAULT_MAX_PENDING_WRITES : options.maxPendingWrites,
      'maxPendingWrites',
    )
    this.backups = new BackupLimit(positive(options.maxConcurrentBackups ?? 2, 'maxConcurrentBackups'))
    const ttl = options.sessionTtlMs ?? DEFAULT_COORDINATOR_SESSION_TTL_MS
    if (!Number.isSafeInteger(ttl) || ttl <= 1000 || ttl > 2147483647)
      throw new RangeError('sessionTtlMs must be between 1001 and 2147483647 milliseconds')
  }
  /**
   * Registers the machine and opens its replication listener.
   *
   * @returns A promise that resolves when the node has started.
   * @public
   */
  start(): Promise<void> {
    if (this.closed) return Promise.reject(new TopologyError('The replication node has closed'))
    this.starting ??= this.startNode().catch(async error => {
      await this.release()
      this.starting = undefined
      throw error
    })
    return this.starting
  }
  private async startNode(): Promise<void> {
    const config = this.options
    const { NodeTransport } = await import('../transport/grpc/node-transport.js')
    const network = new NodeTransport(
      config.nodeId,
      config.transport,
      () => this.session?.liveLease ?? null,
      maxChangeBytes(config.maxChangeBytes),
      config.maxConcurrentSyncs ?? DEFAULT_MAX_CONCURRENT_SYNCS,
    )
    this.network = network
    await network.start()
    const store = await config.coordinator.clusterStore(config.clusterId)
    const controller =
      typeof config.controller === 'boolean' ? { enabled: config.controller } : (config.controller ?? {})
    const session = new NodeSession(
      store,
      config.coordinator,
      await nodeRegistration(config, network.port),
      controller,
      error => config.onError?.(error instanceof Error ? error : new Error(String(error))),
      records => network.update(records),
      new WriteGate(this.maxPendingWrites, DEFAULT_RETRY_AFTER_MS),
      this.backups,
    )
    this.session = session
    network.peerLost = (id, peer) => session.peerLost?.(id, peer)
    network.groupChanged = id => session.poolChanged?.(id)
    await session.start(positive(controller.tickIntervalMs ?? 1000, 'tickIntervalMs'))
  }
  /**
   * Returns the port on which the node accepts replication connections.
   *
   * @returns The bound port, or zero while the listener is closed.
   * @public
   */
  getPort(): number {
    return this.network?.port ?? 0
  }
  /**
   * Connects requests for dormant groups to the pool on this node.
   *
   * @param activate - Opens a registered database for a group member.
   * @param driver - The driver that opens the pool's databases, which settles the feature level that the node registers.
   * @returns The shared session and a function that disconnects the pool.
   * @internal
   */
  async acceptGroups(activate: (id: string) => void, driver: SQLiteDriver) {
    if (this.session) await settleFeatureLevel(this.session, this.options.driver ?? driver)
    const network = this.network
    if (!network || !this.session || network.activate || this.closed)
      throw new TopologyError('A pool needs a started node without another pool')
    network.activate = (id, peer) => {
      const state = this.session?.records?.groups.get(id)
      if (
        !state ||
        !this.session?.liveLease ||
        state.retiredToClusterId !== undefined ||
        !isGroupMember(state, peer) ||
        !isGroupMember(state, this.options.nodeId)
      )
        return
      if (state.currentPrimary?.nodeId === peer || state.currentPrimary?.nodeId === this.options.nodeId) activate(id)
    }
    const disconnect = () => {
      network.activate = undefined
    }
    return { session: this.session, disconnect }
  }
  /**
   * Invites any disconnected members to open this group.
   *
   * @param id - The group identifier.
   * @internal
   */
  connectGroup(id: string): void {
    const group = this.network?.groups.get(id)
    if (group) this.network?.refreshGroup(group)
  }
  /**
   * Attaches the database to a group and starts its engine.
   *
   * @param db - The writable database to replicate.
   * @param config - The group's identity, role, and replication settings.
   * @returns The engine for this database.
   * @throws ReplicationError with `REPLICATION_ERROR` when the database's driver lacks Sirannon SQLite, and either the
   * driver in the node's options has it or the node hosts a group with page replication.
   * @throws ProtocolVersionMismatchError with `PROTOCOL_VERSION_MISMATCH` when the group's feature level is higher than
   * the level that the node supports.
   * @public
   */
  attach(db: Database, config: ReplicationGroupConfig): Promise<ReplicationEngine> {
    boundedId(config.groupId, 'groupId')
    if (config.role !== 'primary' && config.role !== 'replica')
      throw new TopologyError('A group role must be primary or replica')
    if (
      db.readOnly ||
      this.groups.has(config.groupId) ||
      this.attaching.has(config.groupId) ||
      this.byDatabase.has(db.id) ||
      this.openingDatabases.has(db.id)
    )
      throw new TopologyError('Attaching a group requires a writable database and an unused group and database ID')
    this.openingDatabases.add(db.id)
    const opening = this.open(db, config).finally(() => {
      this.attaching.delete(config.groupId)
      this.openingDatabases.delete(db.id)
    })
    this.attaching.set(config.groupId, opening)
    return opening
  }
  private hosted() {
    const { nodeId, driver } = this.options
    return { nodeId, driver, attached: (id: string) => this.groups.has(id) || this.attaching.has(id) }
  }
  private async open(db: Database, group: ReplicationGroupConfig): Promise<ReplicationEngine> {
    await this.start()
    const session = this.session,
      network = this.network
    if (this.closed || !session || !network)
      throw new TopologyError('The replication node closed while attaching its database')
    const config = this.options
    await assertHostsPages(db, session, this.hosted())
    const size = maxChangeBytes(group.maxChangeBytes ?? config.maxChangeBytes)
    if (size > maxChangeBytes(config.maxChangeBytes)) throw new RangeError('The group exceeds the node maxChangeBytes')
    const { GroupTransport } = await import('../transport/grpc/group-transport.js')
    const transport = new GroupTransport(
      network,
      group.groupId,
      id => !!engine.coordinatorState && isGroupMember(engine.coordinatorState, id),
      positive(group.maxPendingBatches ?? DEFAULT_MAX_PENDING_BATCHES, 'maxPendingBatches'),
      size,
    )
    const engine: ReplicationEngine = new ReplicationEngine(
      db,
      pooledWriter(db),
      {
        ...group,
        nodeId: config.nodeId,
        topology: new PrimaryReplicaTopology(group.role),
        transport,
        maxChangeBytes: size,
        changeTracker: group.changeTracker ?? db.replicationTracker,
        snapshotConnectionFactory:
          group.snapshotConnectionFactory ??
          (db.path === ':memory:' ? undefined : () => db.openFileConnection({ readonly: true })),
        coordinator: {
          coordinator: config.coordinator,
          clusterId: config.clusterId,
          groupId: group.groupId,
          votingDataBearingNodeIds: group.votingDataBearingNodeIds,
          sessionTtlMs: config.sessionTtlMs,
          endpoint: config.endpoint,
          replicationEndpoint: config.replicationEndpoint,
          maxReplicaLagMs: group.maxReplicaLagMs,
          compatibility: config.compatibility,
        },
      },
      session,
    )
    const { PageGroup } = await import('./pages/group.js')
    new PageGroup(engine, transport, group.featureLevel, group.snapshotConnectionFactory)
    await engine.start()
    if (db.closed || this.closed) {
      await engine.stop()
      throw new TopologyError('The database or its node closed while the group was starting')
    }
    this.backups.share(db, group.groupId)
    this.groups.set(group.groupId, engine)
    this.byDatabase.set(db.id, engine)
    this.closeListeners.set(
      engine,
      db.addCloseListener(() => this.detach(group.groupId)),
    )
    return engine
  }
  /**
   * Stops the group and releases its transport registrations.
   *
   * @param groupId - The group to stop.
   * @returns A promise that resolves when the group has stopped.
   * @public
   */
  async detach(groupId: string): Promise<void> {
    await this.attaching.get(groupId)
    const engine = this.groups.get(groupId)
    if (!engine) return
    await engine.stop()
    if (this.groups.get(groupId) === engine) {
      this.groups.delete(groupId)
      this.byDatabase.delete(engine.database.id)
      this.closeListeners.get(engine)?.()
      this.closeListeners.delete(engine)
      engine.database.shareBackupLimit(work => work(), 0)
    }
  }
  /**
   * Returns the engine that handles requests for a database.
   *
   * @param id - The registry's database ID.
   * @returns The attached engine, or undefined when the database has no group.
   * @public
   */
  database(id: string) {
    return this.byDatabase.get(id)
  }
  /**
   * Returns the status that the server reports for one database.
   *
   * @param id - The registry's database ID.
   * @returns The group status, or null when the database has no group.
   * @public
   */
  getClusterStatus(id: string) {
    const engine = this.database(id)
    return engine ? toClusterStatusInfo(engine.status(), { databaseId: id }) : null
  }
  /**
   * Returns the coordinator connection and the health of the local groups.
   *
   * @returns The machine's session status, its controller status, and the number of groups in each health state.
   * @public
   */
  status() {
    const groups: Record<NodeHealthState, number> = {
      healthy: 0,
      degraded: 0,
      failing_over: 0,
      unavailable: 0,
      repairing: 0,
      syncing: 0,
    }
    for (const engine of this.groups.values()) groups[engine.status().health.state]++
    const incompatibleController = controllerIsIncompatible(this.session?.records, this.groups.values())
    return {
      nodeId: this.options.nodeId,
      connected: !!this.session?.liveLease,
      controller: this.session?.controller.status ?? 'disabled',
      incompatibleController,
      groups,
    }
  }
  /**
   * Sets the machine's drain record so that the controller can transfer its primaries.
   *
   * @param draining - True to drain this machine, or false to make it eligible again.
   * @returns A promise that resolves when the coordinator records the change.
   * @public
   */
  async setDraining(draining: boolean): Promise<void> {
    await this.start()
    await this.session?.store.setDraining(this.options.nodeId, draining)
  }
  /**
   * Moves an existing group into this node's cluster in one coordinator transaction.
   *
   * @param sourceCluster - The cluster that currently holds the group.
   * @param groupId - The group to move.
   * @returns True when the coordinator moved the group.
   * @public
   */
  async moveGroup(sourceCluster: string, groupId: string): Promise<boolean> {
    const store = await this.options.coordinator.clusterStore(sourceCluster)
    return store.moveGroup(groupId, this.options.clusterId)
  }
  /**
   * Stops every attached group and releases the machine's listener and coordinator session.
   *
   * @returns A promise that resolves when the node has closed.
   * @public
   */
  stop(): Promise<void> {
    for (const group of this.groups.values())
      if (activeTransaction(group))
        return Promise.reject(new TopologyError('Stop the node after its write callback returns'))
    this.closed = true
    this.stopping ??= this.shutdown()
    return this.stopping
  }
  private async shutdown(): Promise<void> {
    await this.starting?.catch(() => undefined)
    await Promise.allSettled(this.attaching.values())
    await this.session?.markStopping().catch(error => this.options.onError?.(error))
    try {
      const groups = [...this.groups.keys()]
      const failures: unknown[] = []
      for (let start = 0; start < groups.length; start += GROUPS_PER_SHUTDOWN_BATCH) {
        const batch = groups.slice(start, start + GROUPS_PER_SHUTDOWN_BATCH)
        const results = await Promise.allSettled(batch.map(id => this.detach(id)))
        for (const result of results) if (result.status === 'rejected') failures.push(result.reason)
      }
      if (failures.length) throw failures[0]
    } finally {
      await this.release()
    }
  }
  private async release(): Promise<void> {
    try {
      await this.session?.stop()
    } finally {
      await this.network?.stop()
      this.session = undefined
      this.network = undefined
    }
  }
}
