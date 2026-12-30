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
   * Sets the driver that opens the databases that you attach. The node opens one in-memory database with it when it
   * starts, to find out whether the driver loads Sirannon SQLite, which reads and installs database pages. A node with
   * Sirannon SQLite registers feature level 7 and creates its groups with page replication, while a node without it
   * registers level 5 and creates them with row replication.
   *
   * When you leave this out, the node checks the driver of the first database that you attach, or the driver of its
   * pool's registry. Until then the coordinator refuses to raise the node's groups above level 5. If you later attach a
   * database whose driver lacks Sirannon SQLite, the node registers level 5, unless it hosts a group at level 6 or 7.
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
   * Selects the feature level at which the primary creates the group. Levels 6 and 7 replicate database pages, and level
   * 5 replicates rows. A group at level 7 also takes less space on disk than one at level 6, because it records one
   * write time for each row and another only for a column that changed at a different time. An existing group keeps its
   * level until you raise it with `raiseFeatureLevel`.
   *
   * When you leave this out, the primary creates the group at level 7, or at level 6 while a shared node with a live
   * session in the cluster registers level 6. If the primary's driver lacks Sirannon SQLite, if its database has no file
   * on disk, or if such a node registers a level below 6, the primary creates the group at level 5 and emits a
   * `SirannonWarning` with the code `SIRANNON_ROW_REPLICATION` through `process.emitWarning`. When you set a level,
   * creation fails while the primary or a shared node with a live session lacks that level.
   *
   * From level 6, every copy needs a file on disk and the same encryption key, or no key on any of them, because each
   * replica installs the primary's pages. Set 5 when your copies use different keys or when a replica is in memory.
   *
   * @public
   */
  featureLevel?: 5 | 6 | 7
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
