import { createHash } from 'node:crypto'
import type { Database } from '../core/database.js'
import { maxChangeBytes } from '../core/sync/change-bytes.js'
import type { NodeHealthState } from '../core/types.js'
import type { NodeTransport } from '../transport/grpc/node-transport.js'
import type { GrpcReplicationOptions } from '../transport/grpc/options.js'
import { toClusterStatusInfo } from './cluster-status.js'
import type { EtcdClusterCoordinator } from './coordinator/etcd.js'
import { isGroupMember } from './coordinator/group-rules.js'
import {
  DEFAULT_COORDINATOR_SESSION_TTL_MS,
  DEFAULT_MAX_CONCURRENT_SYNCS,
  DEFAULT_MAX_PENDING_BATCHES,
} from './engine/constants.js'
import { ReplicationEngine } from './engine/engine.js'
import { TopologyError } from './errors.js'
import { BackupLimit } from './node/backup-limit.js'
import { NodeSession } from './node/node-session.js'
import { pooledWriter } from './node/pooled-writer.js'
import { PrimaryReplicaTopology } from './topology/primary-replica.js'
import type { CoordinatorModeConfig, ReplicationConfig, TopologyRole } from './types.js'

export interface ReplicationNodeOptions
  extends Pick<
    CoordinatorModeConfig,
    'clusterId' | 'sessionTtlMs' | 'endpoint' | 'replicationEndpoint' | 'compatibility' | 'controller'
  > {
  nodeId: string
  coordinator: EtcdClusterCoordinator
  transport: GrpcReplicationOptions
  maxChangeBytes?: number
  maxConcurrentSyncs?: number
  maxConcurrentBackups?: number
  onError?: (error: Error) => void
}
export interface ReplicationGroupConfig
  extends Omit<
    ReplicationConfig,
    'nodeId' | 'coordinator' | 'topology' | 'transport' | 'transportConfig' | 'maxConcurrentSyncs'
  > {
  groupId: string
  role: TopologyRole
  votingDataBearingNodeIds?: string[]
  maxReplicaLagMs?: number
}

function positive(value: number, label: string): number {
  if (!Number.isSafeInteger(value) || value < 1) throw new RangeError(label + ' must be a positive integer')
  return value
}
function boundedId(id: string, label: string): void {
  if (typeof id !== 'string' || !id.trim() || Buffer.byteLength(id) > 1024)
    throw new TopologyError(label + ' must contain between 1 and 1024 bytes')
}

export class ReplicationNode {
  private readonly groups = new Map<string, ReplicationEngine>()
  private readonly byDatabase = new Map<string, ReplicationEngine>()
  private readonly attaching = new Map<string, Promise<ReplicationEngine>>()
  private readonly openingDatabases = new Set<string>()
  private session?: NodeSession
  private network?: NodeTransport
  private starting?: Promise<void>
  private stopping?: Promise<void>
  private closed = false
  private readonly backups: BackupLimit
  constructor(readonly options: ReplicationNodeOptions) {
    boundedId(options.nodeId, 'nodeId')
    boundedId(options.clusterId, 'clusterId')
    maxChangeBytes(options.maxChangeBytes)
    positive(options.maxConcurrentSyncs ?? DEFAULT_MAX_CONCURRENT_SYNCS, 'maxConcurrentSyncs')
    this.backups = new BackupLimit(positive(options.maxConcurrentBackups ?? 2, 'maxConcurrentBackups'))
    const ttl = options.sessionTtlMs ?? DEFAULT_COORDINATOR_SESSION_TTL_MS
    if (!Number.isSafeInteger(ttl) || ttl <= 1000 || ttl > 2147483647)
      throw new RangeError('sessionTtlMs must be between 1001 and 2147483647 milliseconds')
  }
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
    const registration = {
      nodeId: config.nodeId,
      clusterId: config.clusterId,
      endpoint: config.endpoint,
      replicationEndpoint: config.replicationEndpoint ?? `${config.transport.host ?? '127.0.0.1'}:${network.port}`,
      ttlMs: config.sessionTtlMs ?? DEFAULT_COORDINATOR_SESSION_TTL_MS,
      groupIds: [],
      voting: true,
      dataBearing: true,
      featureLevel: 4,
      compatibility: config.compatibility,
    }
    const session = new NodeSession(
      store,
      config.coordinator,
      registration,
      controller,
      error => config.onError?.(error instanceof Error ? error : new Error(String(error))),
      records => network.update(records),
    )
    this.session = session
    await session.start(positive(controller.tickIntervalMs ?? 1000, 'tickIntervalMs'))
  }
  getPort(): number {
    return this.network?.port ?? 0
  }
  attach(db: Database, config: ReplicationGroupConfig): Promise<ReplicationEngine> {
    boundedId(config.groupId, 'groupId')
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
  private async open(db: Database, group: ReplicationGroupConfig): Promise<ReplicationEngine> {
    await this.start()
    const session = this.session,
      network = this.network
    if (this.closed || !session || !network)
      throw new TopologyError('The replication node closed while attaching its database')
    const config = this.options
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
        snapshotConnectionFactory: group.snapshotConnectionFactory ?? (() => db.openFileConnection({ readonly: true })),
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
    await engine.start()
    const phase = createHash('sha256').update(group.groupId).digest().readUInt32BE() / 2 ** 32
    db.shareBackupLimit(work => this.backups.run(work), phase)
    this.groups.set(group.groupId, engine)
    this.byDatabase.set(db.id, engine)
    db.addCloseListener(() => this.detach(group.groupId))
    return engine
  }
  async detach(groupId: string): Promise<void> {
    await this.attaching.get(groupId)
    const engine = this.groups.get(groupId)
    if (!engine) return
    await engine.stop()
    if (this.groups.get(groupId) === engine) {
      this.groups.delete(groupId)
      this.byDatabase.delete(engine.database.id)
    }
  }
  database(id: string) {
    return this.byDatabase.get(id)
  }
  getClusterStatus(id: string) {
    const engine = this.database(id)
    return engine ? toClusterStatusInfo(engine.status(), { databaseId: id }) : null
  }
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
    const records = this.session?.records
    const node = records?.controller?.metadata?.nodeId
    const holder = typeof node === 'string' ? node : records?.controller?.holderId
    const incompatibleController = !!holder && (records?.sessions.get(holder)?.featureLevel ?? 0) < 4
    return {
      nodeId: this.options.nodeId,
      connected: !!this.session?.liveLease,
      controller: this.session?.controller.status ?? 'disabled',
      incompatibleController,
      groups,
    }
  }
  async setDraining(draining: boolean): Promise<void> {
    await this.start()
    await this.session?.store.setDraining(this.options.nodeId, draining)
  }
  async moveGroup(sourceCluster: string, groupId: string): Promise<boolean> {
    const store = await this.options.coordinator.clusterStore(sourceCluster)
    return store.moveGroup(groupId, this.options.clusterId)
  }
  stop(): Promise<void> {
    this.closed = true
    this.stopping ??= this.shutdown()
    return this.stopping
  }
  private async shutdown(): Promise<void> {
    await this.starting?.catch(() => undefined)
    await Promise.allSettled(this.attaching.values())
    try {
      await Promise.all([...this.groups.keys()].map(id => this.detach(id)))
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
