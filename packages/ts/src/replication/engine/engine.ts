import type { ChangeTracker } from '../../core/cdc/change-tracker.js'
import type { Database } from '../../core/database.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { LWWResolver } from '../../core/sync/conflict/lww.js'
import { HLC } from '../../core/sync/hlc.js'
import type { Transaction } from '../../core/transaction.js'
import type {
  ExecuteResult,
  Params,
  QueryOptions,
  QueryWithColumnsOptions,
  QueryWithColumnsResult,
} from '../../core/types.js'
import type { CoordinatorWatchDisposer, ReplicationGroupState } from '../coordinator/types.js'
import type { ReplicationLog } from '../log.js'
import type { NodeSession } from '../node/node-session.js'
import { pooledWriter, privateWriter } from '../node/pooled-writer.js'
import { generateNodeId } from '../node-id.js'
import { PeerTracker } from '../peer-tracker.js'
import type {
  ConflictResolver,
  ForwardedTransactionResult,
  ReplicationConfig,
  ReplicationErrorEvent,
  ReplicationStatus,
  SyncState,
} from '../types.js'
import { queryWithColumns } from './column-reads.js'
import { ControllerRuntime } from './controller-runtime.js'
import {
  GroupStateRefresh,
  getCoordinatorMessageFields,
  getForwardingPrimaryPeerId,
  verifyPrimaryAuthority,
} from './coordinator-authority.js'
import { assertCoordinatorModeConfig } from './coordinator-config.js'
import { markCoordinatorSyncReady } from './coordinator-membership.js'
import { execute, executeBatch, executeTransaction, forwardStatements, query, transaction } from './data-api.js'
import { createEngineLog } from './engine-log.js'
import { InSyncState } from './in-sync-state.js'
import { type CoordinatorStampedMessage, initialSyncState } from './internal-types.js'
import { LocalExecutor } from './local-executor.js'
import { MemberAddresses } from './member-addresses.js'
import { nodeStatus } from './node-health.js'
import { RejoinState } from './rejoin-state.js'
import { ReplicationProgress } from './replication-progress.js'
import { SenderLoop } from './sender-loop.js'
import { engineSettings } from './settings.js'
import { startEngine, stopEngine } from './startup.js'
import { SyncJoiner } from './sync-joiner.js'
import { SyncServer } from './sync-server.js'
import type { TableStreamDigest } from './sync-verification.js'
import { TermHistory } from './term-history.js'
import { activeTransaction } from './transaction-context.js'

/**
 * Coordinates replication for a single database node.
 *
 * The engine exposes its state and dependencies as properties, so that the
 * helper modules that implement it can share one mutable instance.
 *
 * @public
 */
export class ReplicationEngine extends ReplicationProgress {
  /** @internal */
  readonly database: Database
  /** @internal */
  readonly writerConn: SQLiteConnection
  /** @internal */
  readonly usesDatabaseWriter: boolean
  /** @internal */
  readonly config: ReplicationConfig
  /**
   * Identifies this node, and the engine stamps it on every change that this node writes.
   */
  readonly nodeId: string
  /** @internal */
  readonly hlc: HLC
  /** @internal */
  readonly log: ReplicationLog
  /** @internal */
  readonly peerTracker = new PeerTracker()
  /** @internal */
  readonly history = new TermHistory()
  /** @internal */
  readonly defaultResolver: ConflictResolver
  /** @internal */
  readonly tracker: ChangeTracker | undefined
  /** @internal */
  readonly snapshotConnectionFactory: (() => Promise<SQLiteConnection>) | undefined

  /** @internal */
  readonly batchSize: number
  /** @internal */
  readonly batchIntervalMs: number
  /** @internal */
  readonly maxClockDriftMs: number
  /** @internal */
  readonly maxPendingBatches: number
  /** @internal */
  readonly maxBatchChanges: number
  /** @internal */
  readonly ackTimeoutMs: number

  /** @internal */
  readonly initialSync: boolean
  /** @internal */
  readonly syncBatchSize: number
  /** @internal */
  readonly maxConcurrentSyncs: number
  /** @internal */
  readonly maxSyncDurationMs: number
  /** @internal */
  readonly maxSyncLagBeforeReady: number
  /** @internal */
  readonly syncAckTimeoutMs: number
  /** @internal */
  readonly catchUpDeadlineMs: number
  /** @internal */
  readonly copyRates: { fullCopy: number | undefined; compaction: number }
  /** @internal */
  readonly resumeFromSeq: bigint | undefined

  /** @internal */
  running = false
  /** @internal */
  backgroundWrites = 0
  /** @internal */
  coordinatorState: ReplicationGroupState | null = null
  /** @internal */
  coordinatorAuthority = false
  /** @internal */
  coordinatorDemotionHandler: ((state: ReplicationGroupState) => void) | null = null
  /** @internal */
  controllerState: 'disabled' | 'standby' | 'active' | 'lost' = 'disabled'
  /** @internal */
  readonly controller = new ControllerRuntime()
  /** @internal */
  readonly rejoin = new RejoinState()
  /** @internal */
  readonly memberAddresses = new MemberAddresses()
  /** @internal */
  readonly groupStateRefresh = new GroupStateRefresh()
  /** @internal */
  nodeSessionLeaseId: string | null = null
  /** @internal */
  nodeSessionVoting: boolean | null = null
  /** @internal */
  coordinatorWatchDisposer: CoordinatorWatchDisposer | null = null
  /** @internal */
  nodeSessionWatchDisposer: CoordinatorWatchDisposer | null = null
  /** @internal */
  liveNodeIds: string[] | null = null
  /** @internal */
  coordinatorLeaseTimer: ReturnType<typeof setInterval> | null = null
  /** @internal */
  coordinatorSessionRestoring = false
  /** @internal */
  coordinatorLastContactMs = 0
  /** @internal */
  readonly inSync = new InSyncState()
  /** @internal */
  readonly expectedBatchIndex = new Map<string, number>()
  /** @internal */
  readonly syncTableDigests = new Map<string, TableStreamDigest>()
  /** @internal */
  syncState: SyncState = initialSyncState()

  /** @internal */
  readonly localExecutor: LocalExecutor
  /** @internal */
  readonly syncServer: SyncServer
  /** @internal */
  readonly syncJoiner: SyncJoiner
  /** @internal */
  readonly senderLoop: SenderLoop

  /**
   * Holds the shared coordinator session when a replication node hosts this group.
   *
   * @internal
   */
  readonly host?: NodeSession

  /**
   * Replicates writes through the database writer, including its worker thread when enabled.
   * @param database - The open database to replicate.
   * @param config - The topology, transport, and replication settings.
   */
  constructor(database: Database, config: ReplicationConfig)
  constructor(database: Database, writerConn: SQLiteConnection, config: ReplicationConfig, host?: NodeSession)
  constructor(
    database: Database,
    writer: SQLiteConnection | ReplicationConfig,
    explicitConfig?: ReplicationConfig,
    host?: NodeSession,
  ) {
    super()
    this.host = host
    this.database = database
    const config = 'topology' in writer ? writer : explicitConfig
    if (!config) throw new TypeError('A replication configuration is required')
    this.writerConn = 'topology' in writer ? pooledWriter(database) : host ? writer : privateWriter(writer)
    this.usesDatabaseWriter = 'topology' in writer || !!host
    this.config = config
    assertCoordinatorModeConfig(config)
    this.nodeId = config.nodeId ?? generateNodeId()
    this.hlc = new HLC(this.nodeId)
    this.tracker = config.changeTracker ?? ('topology' in writer ? database.replicationTracker : undefined)
    this.log = createEngineLog(this)
    this.defaultResolver = config.defaultConflictResolver ?? new LWWResolver()
    const settings = engineSettings(config)
    this.batchSize = settings.batchSize
    this.batchIntervalMs = settings.batchIntervalMs
    this.maxClockDriftMs = settings.maxClockDriftMs
    this.maxPendingBatches = settings.maxPendingBatches
    this.maxBatchChanges = settings.maxBatchChanges
    this.ackTimeoutMs = settings.ackTimeoutMs
    this.initialSync = settings.initialSync
    this.syncBatchSize = settings.syncBatchSize
    this.maxConcurrentSyncs = settings.maxConcurrentSyncs
    this.maxSyncDurationMs = settings.maxSyncDurationMs
    this.maxSyncLagBeforeReady = settings.maxSyncLagBeforeReady
    this.syncAckTimeoutMs = settings.syncAckTimeoutMs
    this.catchUpDeadlineMs = settings.catchUpDeadlineMs
    this.copyRates = { fullCopy: settings.maxCopyBytesPerSecond, compaction: settings.maxCompactionBytesPerSecond }
    this.resumeFromSeq = config.resumeFromSeq
    this.snapshotConnectionFactory = config.snapshotConnectionFactory

    this.localExecutor = new LocalExecutor(this)
    this.syncServer = new SyncServer(this)
    this.syncJoiner = new SyncJoiner(this)
    this.senderLoop = new SenderLoop(this)
  }

  /**
   * Connects the transport and starts replicating. When this node is a replica without a complete, current copy, it
   * also requests a full copy from a source peer, and the returned promise resolves before that copy finishes.
   */
  async start(): Promise<void> {
    try {
      await startEngine(this)
    } catch (err) {
      await this.stop().catch(() => {})
      throw err
    }
  }

  /**
   * Stops replicating, aborts every first sync that this node serves, and disconnects the transport.
   */
  async stop(): Promise<void> {
    await stopEngine(this)
  }

  /**
   * Returns this node's replication status.
   *
   * @returns The node's role, peers, sequence position, sync state, health, and coordinator group state.
   */
  status(): ReplicationStatus {
    return nodeStatus(this)
  }

  /**
   * Executes a read, and throws when this node is still syncing or cannot meet the read concern.
   *
   * @param sql - The statement to execute.
   * @param params - The values to bind to the statement, named or positional.
   * @param options - The read concern for this statement.
   * @returns The rows that the statement returns.
   */
  query<T>(sql: string, params?: Params, options?: QueryOptions): Promise<T[]> {
    return query<T>(this, sql, params, options)
  }

  /**
   * Executes a read and returns each column's details with each row as an array, stopping at `maxRows` and
   * `maxBytes`, and throws when this node is still syncing or cannot meet the read concern.
   *
   * @param sql - The statement to execute.
   * @param params - The values to bind to the statement, named or positional.
   * @param options - The read concern and the two limits for this statement.
   * @returns The columns, the rows, and the limit that stopped the read.
   */
  queryWithColumns(sql: string, params?: Params, options?: QueryWithColumnsOptions): Promise<QueryWithColumnsResult> {
    return queryWithColumns(this, sql, params, options)
  }

  /**
   * Executes one write on this node, or forwards it to the primary when this node cannot accept writes and
   * `writeForwarding` is on.
   *
   * @param sql - The statement to execute.
   * @param params - The values to bind to the statement, named or positional.
   * @param options - The write concern for this statement, which the primary also applies to a forwarded write before it answers.
   * @returns The number of rows that changed and the ID of the last inserted row.
   */
  execute(sql: string, params?: Params, options?: QueryOptions): Promise<ExecuteResult> {
    return this.admitWrite(() => execute(this, sql, params, options))
  }

  /**
   * Executes one statement once for each parameter set and commits every set in one transaction, on this node or, when
   * this node forwards the batch, on the primary.
   *
   * @param sql - The statement to execute for each parameter set.
   * @param paramsBatch - One parameter set per execution.
   * @param options - The write concern for the batch, which the primary also applies to a forwarded batch before it answers.
   * @returns One result per parameter set, in order.
   */
  executeBatch(sql: string, paramsBatch: Params[], options?: QueryOptions): Promise<ExecuteResult[]> {
    return this.admitWrite(() => executeBatch(this, sql, paramsBatch, options))
  }

  /**
   * Executes a fixed list of statements in one transaction on this node, or forwards them to the primary, which
   * executes them in one transaction, when this node cannot accept writes and `writeForwarding` is on.
   *
   * @param statements - The statements to execute, in order, each with its parameters.
   * @param options - The write concern for the transaction, which the primary also applies to forwarded statements before it answers.
   * @returns One result per statement, in order.
   */
  executeTransaction(
    statements: readonly { sql: string; params?: Params }[],
    options?: QueryOptions,
  ): Promise<ExecuteResult[]> {
    return this.admitWrite(() => executeTransaction(this, statements, options))
  }

  /**
   * Calls `fn` inside one transaction on this node. On a node that cannot accept writes, it throws a `TopologyError`,
   * since the engine forwards only the statements that `execute`, `executeBatch`, and `executeTransaction` receive.
   *
   * @param fn - The function that receives the transaction and executes statements on it.
   * @param options - The write concern to wait for after the transaction commits.
   * @returns The value that `fn` resolves to.
   */
  transaction<T>(fn: (tx: Transaction) => Promise<T>, options?: QueryOptions): Promise<T> {
    return this.admitWrite(() => transaction<T>(this, fn, options))
  }

  /**
   * Sends the statements to the primary, which executes them in one transaction, and returns the primary's result.
   * When this node is the primary, it executes them here in the same way.
   *
   * @param statements - The statements to execute, in order, each with its parameters.
   * @param options - The write concern that the primary applies to the statements before it answers.
   * @returns The result of each statement, in order, and the request ID.
   */
  forwardStatements(
    statements: Array<{ sql: string; params?: Params }>,
    options?: QueryOptions,
  ): Promise<ForwardedTransactionResult> {
    return this.admitWrite(() => forwardStatements(this, statements, options))
  }

  private admitWrite<T>(work: () => Promise<T>): Promise<T> {
    return this.host && !activeTransaction(this) ? this.host.writes.run(work) : work()
  }

  /** @internal */
  emitError(event: ReplicationErrorEvent): void {
    if (this.listenerCount('replication-error') > 0) {
      try {
        this.emit('replication-error', event)
      } catch {}
    }
  }

  /** @internal */
  isCoordinatorMode(): boolean {
    return this.config.coordinator !== undefined
  }

  /** @internal */
  verifyPrimaryAuthority(): Promise<ReplicationGroupState> {
    return verifyPrimaryAuthority(this)
  }

  /** @internal */
  markCoordinatorSyncReady(): Promise<void> {
    return markCoordinatorSyncReady(this)
  }

  /** @internal */
  getCurrentPrimaryPeerId(): string | null {
    return getForwardingPrimaryPeerId(this)
  }

  /**
   * Returns a copy of an outgoing replication message with this node's group ID and primary term added.
   *
   * @internal
   */
  decorate<T extends CoordinatorStampedMessage>(message: T): T {
    return { ...message, ...getCoordinatorMessageFields(this) }
  }
}
