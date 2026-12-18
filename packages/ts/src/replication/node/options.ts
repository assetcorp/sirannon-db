import type { SQLiteDriver } from '../../core/driver/types.js'
import type { GrpcReplicationOptions } from '../../transport/grpc/options.js'
import type { EtcdClusterCoordinator } from '../coordinator/etcd.js'
import type { CoordinatorModeConfig, ReplicationConfig, TopologyRole } from '../types.js'

/**
 * Configures the coordinator session and gRPC listener that every database on a machine shares.
 *
 * @public
 */
export interface ReplicationNodeOptions
  extends Pick<
    CoordinatorModeConfig,
    'clusterId' | 'sessionTtlMs' | 'endpoint' | 'replicationEndpoint' | 'compatibility' | 'controller'
  > {
  /**
   * Identifies this machine to the other nodes in the cluster.
   *
   * @public
   */
  nodeId: string
  /**
   * Supplies the etcd connection for the machine's session and its groups.
   *
   * @public
   */
  coordinator: EtcdClusterCoordinator
  /**
   * Configures the machine's gRPC listener and peer connections.
   *
   * @public
   */
  transport: GrpcReplicationOptions
  /**
   * Sets the driver that opens the databases you attach, so that the node can join groups at feature level 6. The
   * node opens one in-memory database with it when it starts, and registers level 6 only when the driver loads
   * Sirannon SQLite, which reads and installs database pages. Without a driver, or with one that lacks Sirannon
   * SQLite, the node registers level 5, so the coordinator never raises one of its groups to page replication.
   *
   * @public
   */
  driver?: SQLiteDriver
  /**
   * Sets the maximum size in bytes that any attached group can allow for an encoded change. The default is 64 MiB.
   *
   * @public
   */
  maxChangeBytes?: number
  /**
   * Limits the number of concurrent first-copy streams on this machine. The default is two.
   *
   * @public
   */
  maxConcurrentSyncs?: number
  /**
   * Limits the number of backups that may copy data at the same time across this machine. The default is two.
   *
   * @public
   */
  maxConcurrentBackups?: number
  /** Limits outstanding client writes across all groups, including writes awaiting acknowledgement. Defaults to 1024. */
  maxPendingWrites?: number
  /**
   * Receives errors from the shared coordinator session or controller.
   *
   * @public
   */
  onError?: (error: Error) => void
}
/**
 * Configures one replicated database on a shared node.
 *
 * @public
 */
export interface ReplicationGroupConfig
  extends Omit<
    ReplicationConfig,
    'nodeId' | 'coordinator' | 'topology' | 'transport' | 'transportConfig' | 'maxConcurrentSyncs'
  > {
  /**
   * Identifies the group within the coordinator cluster.
   *
   * @public
   */
  groupId: string
  /**
   * Sets the role that this copy requests when the group starts.
   *
   * @public
   */
  role: TopologyRole
  /**
   * Selects the feature level when the primary creates the group. Level 5 copies rows by default.
   * Set this to 6 to copy pages from the first snapshot with Sirannon SQLite. Existing groups keep their level.
   *
   * @public
   */
  featureLevel?: 5 | 6
  /**
   * Lists the data-bearing nodes that vote when the group chooses a primary.
   *
   * @public
   */
  votingDataBearingNodeIds?: string[]
  /**
   * Sets the longest interval in milliseconds that a replica can fall behind before the primary removes it from the in-sync set.
   *
   * @public
   */
  maxReplicaLagMs?: number
}
