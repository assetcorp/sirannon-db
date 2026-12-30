export { FieldMergeResolver } from '../core/sync/conflict/field-merge.js'
export { LWWResolver } from '../core/sync/conflict/lww.js'
export { PrimaryWinsResolver } from '../core/sync/conflict/primary-wins.js'
export { HLC } from '../core/sync/hlc.js'
export type { RolledBackChange } from '../core/system-catalog/rolled-back-changes-table.js'
export type { CoordinatorBackupGroupOptions } from './backup-group.js'
export { coordinatorBackupGroup } from './backup-group.js'
export {
  type ClusterStatusOptions,
  toClusterReadEndpoints,
  toClusterStatusInfo,
  toReplicationStatusInfo,
} from './cluster-status.js'
export type {
  AcquireControllerLeaseInput,
  AcquireControllerLeaseResult,
  AdmitNodeToInSyncSetInput,
  AdmitTakeoverCandidateInput,
  ClusterCoordinator,
  CompareAndAdvancePrimaryTermInput,
  CompareAndAdvancePrimaryTermResult,
  ControllerLeaseWatcher,
  CoordinatorCompatibilityMetadata,
  CoordinatorLease,
  CoordinatorNodeSession,
  CoordinatorPrimary,
  CoordinatorWatchDisposer,
  NodeSessionWatcher,
  PromoteEligibleReplicaInput,
  RecordedHistoryTail,
  RecordHistoryTailInput,
  RegisterNodeSessionInput,
  ReplicationGroupState,
  ReplicationGroupWatcher,
  SetReplicationGroupStateInput,
  UpdateInSyncSetInput,
  UpdateNodeMaintenanceInput,
} from './coordinator/types.js'
export { ReplicationEngine } from './engine.js'
export {
  AuthorityError,
  BatchValidationError,
  ConflictError,
  CoordinatorError,
  FailoverError,
  NodeDrainingError,
  NodeNotInSyncError,
  NoSafePrimaryError,
  ProtocolVersionMismatchError,
  ReadConcernError,
  ReplicationError,
  StalePrimaryError,
  SyncError,
  TopologyError,
  TransportError,
  UnsafeRecoveryRequiredError,
  WriteConcernError,
} from './errors.js'
export { executeOnce, type RetryableWrite, WRITE_RECEIPTS_SCHEMA } from './execute-once.js'
export { ReplicationLog } from './log.js'
export { type ReplicationGroupConfig, ReplicationNode, type ReplicationNodeOptions } from './node.js'
export { generateNodeId, validateNodeId } from './node-id.js'
export { PeerTracker } from './peer-tracker.js'
export type { PooledGroup, ReplicationPoolOptions } from './pool-types.js'
export { ReplicationPool } from './replication-pool.js'
export { clearRolledBackChanges, rolledBackChanges } from './rolled-back-changes.js'
export { PrimaryReplicaTopology } from './topology/primary-replica.js'
export type {
  ApplyResult,
  ConflictContext,
  ConflictResolution,
  ConflictResolver,
  ForwardedTransaction,
  ForwardedTransactionResult,
  HLCTimestamp,
  NodeInfo,
  PeerState,
  ReplicationAck,
  ReplicationBatch,
  ReplicationChange,
  ReplicationConfig,
  ReplicationErrorEvent,
  ReplicationStatus,
  ReplicationTransport,
  SyncAck,
  SyncBatch,
  SyncComplete,
  SyncHistoryPoint,
  SyncPhase,
  SyncRequest,
  SyncState,
  SyncTableManifest,
  Topology,
  TopologyRole,
  TransportConfig,
} from './types.js'
