import { AuthorityError, CoordinatorError } from '../errors.js'
import { EtcdClusterStore } from './etcd-cluster-store.js'
import { parseGroupState, parseLeaseIdForEntry, parseNodeSession } from './etcd-codec.js'
import {
  assertEtcdOptions,
  type EtcdClusterCoordinatorOptions,
  type EtcdConnection,
  nodeSessionKey,
  normaliseKeyPrefix,
  replicationGroupKey,
  toEtcdOptions,
} from './etcd-connection.js'
import { acquireEtcdControllerLease, watchEtcdControllerLease } from './etcd-controller-lease.js'
import { EtcdGroupStore } from './etcd-group-store.js'
import { EtcdLeaseRegistry, revokeLeaseQuietly } from './etcd-lease-registry.js'
import { renewEtcdLease } from './etcd-lease-renewal.js'
import { loadEtcd3Module } from './etcd-loader.js'
import { registerEtcdNodeSession, updateEtcdSessionFeatureLevel } from './etcd-session-registration.js'
import { watchEtcdNodeSessions } from './etcd-session-watch.js'
import { admitEtcdTakeoverCandidate, recordEtcdHistoryTail } from './etcd-takeover.js'
import { EtcdWatchers } from './etcd-watches.js'
import { assertNonEmpty, assertPositiveTtl } from './group-rules.js'
import type {
  AcquireControllerLeaseInput,
  AcquireControllerLeaseResult,
  AddVoterInput,
  AdmitNodeToInSyncSetInput,
  AdmitTakeoverCandidateInput,
  ClusterCoordinator,
  CompareAndAdvancePrimaryTermInput,
  CompareAndAdvancePrimaryTermResult,
  ControllerLeaseWatcher,
  CoordinatorNodeSession,
  CoordinatorWatchDisposer,
  CreateReplicationGroupStateResult,
  NodeSessionWatcher,
  PromoteEligibleReplicaInput,
  RaiseFeatureLevelInput,
  RecordHistoryTailInput,
  RegisterNodeSessionInput,
  RemoveVoterInput,
  ReplicationGroupState,
  ReplicationGroupWatcher,
  SetReplicationGroupStateInput,
  UpdateInSyncSetInput,
  UpdateNodeMaintenanceInput,
  VoterChangeResult,
} from './types.js'

export type { EtcdClusterCoordinatorOptions } from './etcd-connection.js'

/**
 * Stores primary authority, node sessions, group state, and the in-sync set in etcd.
 *
 * Build one with {@link createEtcdCoordinator}. The coordinator loads the `etcd3` package the first time that one of its methods connects to etcd. When this process cannot load that package, the call fails with a `SirannonError` whose code is `COORDINATOR_DEPENDENCY_MISSING`.
 *
 * @public
 */
export class EtcdClusterCoordinator implements ClusterCoordinator {
  private readonly options: EtcdClusterCoordinatorOptions
  private connection: Promise<EtcdConnection> | null = null
  private readonly onWatcherError: ((error: Error) => void) | undefined
  private readonly leases: EtcdLeaseRegistry
  private readonly watchers = new EtcdWatchers()

  constructor(options: EtcdClusterCoordinatorOptions) {
    assertEtcdOptions(options)
    this.options = options
    this.onWatcherError = options.onWatcherError
    this.leases = new EtcdLeaseRegistry(this.onWatcherError)
  }

  /** Tries to acquire the controller lease, and returns whether it succeeded along with the current lease. */
  async tryAcquireControllerLease(input: AcquireControllerLeaseInput): Promise<AcquireControllerLeaseResult> {
    assertNonEmpty(input.clusterId, 'clusterId')
    assertNonEmpty(input.holderId, 'holderId')
    assertPositiveTtl(input.ttlMs)

    const { namespace } = await this.connect()
    return acquireEtcdControllerLease(namespace, this.leases, input)
  }

  /** Calls `watcher` with the current controller lease when the watch starts and after each change, and returns a function that stops the watch. */
  async watchControllerLease(clusterId: string, watcher: ControllerLeaseWatcher): Promise<CoordinatorWatchDisposer> {
    assertNonEmpty(clusterId, 'clusterId')
    const { namespace } = await this.connect()
    return watchEtcdControllerLease(namespace, clusterId, watcher, this.watchers, this.onWatcherError)
  }

  /**
   * Returns true once etcd extends the lease, and false when the lease has expired or this coordinator never granted
   * it. When etcd gives no answer, the method throws a `CoordinatorError`, so that the caller keeps the lease and tries
   * the renewal again once etcd answers.
   */
  async renewLease(leaseId: string, ttlMs: number): Promise<boolean> {
    assertNonEmpty(leaseId, 'leaseId')
    assertPositiveTtl(ttlMs)
    return renewEtcdLease(this.leases, async () => (await this.connect()).namespace, leaseId, ttlMs)
  }

  /** Deletes a lease's key if the key still refers to that lease, then revokes the lease, and returns whether the delete succeeded. */
  async releaseLease(leaseId: string): Promise<boolean> {
    assertNonEmpty(leaseId, 'leaseId')
    const entry = this.leases.get(leaseId)
    if (!entry) {
      return false
    }

    this.leases.forget(leaseId)
    const { namespace } = await this.connect()
    const currentValue = await namespace.get(entry.key).string()
    const currentLeaseId = currentValue ? parseLeaseIdForEntry(entry.kind, currentValue) : null
    let released = false
    if (currentLeaseId === leaseId && currentValue) {
      const result = await namespace
        .if(entry.key, 'Value', '==', currentValue)
        .then(namespace.delete().key(entry.key))
        .commit()
      released = result.succeeded === true
    }
    await revokeLeaseQuietly(entry.lease)
    return released
  }

  /**
   * Returns a new session that records one node as a live member of the cluster. When an earlier process of the same
   * node left a session behind, the coordinator replaces that session with the new one, because a node ID names one
   * durable copy of the database and only the process that now has that copy open uses the ID.
   */
  async registerNodeSession(input: RegisterNodeSessionInput): Promise<CoordinatorNodeSession> {
    assertNonEmpty(input.clusterId, 'clusterId')
    assertNonEmpty(input.nodeId, 'nodeId')
    assertPositiveTtl(input.ttlMs)

    const { namespace } = await this.connect()
    return registerEtcdNodeSession(namespace, this.leases, input)
  }

  /**
   * Changes the feature level that a live session registers, and keeps the session's lease.
   *
   * @param leaseId - The lease of a session that this coordinator registered.
   * @param featureLevel - The highest feature level that the node supports.
   * @returns True once etcd stores the level, and false when the lease no longer holds the node's session.
   * @internal
   */
  async updateSessionFeatureLevel(leaseId: string, featureLevel: number): Promise<boolean> {
    const { namespace } = await this.connect()
    return updateEtcdSessionFeatureLevel(namespace, this.leases, leaseId, featureLevel)
  }

  /**
   * Returns the ID of the etcd cluster that stores a node's session, so that the node can compare it with the cluster
   * that answers its later reads.
   *
   * @param leaseId - The lease of a session that this coordinator registers.
   * @returns The cluster's ID, or null when this coordinator holds no such session.
   * @internal
   */
  leaseStoreId(leaseId: string): string | null {
    return this.leases.get(leaseId)?.storeId ?? null
  }

  /** Returns one node's session, or null once its lease expires. */
  async getLiveNodeSession(clusterId: string, nodeId: string): Promise<CoordinatorNodeSession | null> {
    assertNonEmpty(clusterId, 'clusterId')
    assertNonEmpty(nodeId, 'nodeId')
    const { namespace } = await this.connect()
    const value = await namespace.get(nodeSessionKey(clusterId, nodeId)).string()
    return value ? parseNodeSession(value) : null
  }

  /** Calls `watcher` with the IDs of every node that holds a live session, and returns a function that stops the watch. */
  async watchNodeSessions(clusterId: string, watcher: NodeSessionWatcher): Promise<CoordinatorWatchDisposer> {
    assertNonEmpty(clusterId, 'clusterId')
    const { namespace } = await this.connect()
    return watchEtcdNodeSessions(namespace, clusterId, watcher, this.watchers, this.onWatcherError)
  }

  /** Ends one node's session at once by releasing its leases. */
  async deregisterNodeSession(clusterId: string, nodeId: string): Promise<void> {
    assertNonEmpty(clusterId, 'clusterId')
    assertNonEmpty(nodeId, 'nodeId')
    for (const leaseId of this.leases.leaseIdsForKey(nodeSessionKey(clusterId, nodeId))) {
      await this.releaseLease(leaseId)
    }
  }

  /** Writes the group's state, which creates a new group or replaces an existing one. */
  async setReplicationGroupState(input: SetReplicationGroupStateInput): Promise<ReplicationGroupState> {
    const { groups } = await this.connect()
    return groups.setReplicationGroupState(input)
  }

  /** Writes the group's state only when etcd holds none for the group, and returns whether this call created it. */
  async createReplicationGroupState(input: SetReplicationGroupStateInput): Promise<CreateReplicationGroupStateResult> {
    const { groups } = await this.connect()
    return groups.createReplicationGroupState(input)
  }

  /** Records a node as a pending voter and marks it repairing, while the group's voters match the expected list. */
  async addVoter(input: AddVoterInput): Promise<VoterChangeResult> {
    const { groups } = await this.connect()
    return groups.addVoter(input)
  }

  /** Removes a voter or a pending voter from the group, while the group's voters match the expected list. */
  async removeVoter(input: RemoveVoterInput): Promise<VoterChangeResult> {
    const { groups } = await this.connect()
    return groups.removeVoter(input)
  }

  /** Raises the group's feature level, while every member holds a live session that supports the new level. */
  async raiseFeatureLevel(input: RaiseFeatureLevelInput): Promise<ReplicationGroupState | null> {
    const { groups } = await this.connect()
    return groups.raiseFeatureLevel(input)
  }

  /**
   * Reads the group and verifies the caller's session in one coordinator transaction.
   *
   * @param clusterId - The cluster that holds the group.
   * @param groupId - The group to read.
   * @param nodeId - The node whose registration the lease must hold.
   * @param leaseId - The caller's session lease.
   * @returns The group state, or null when the group has no record.
   * @public
   */
  async getGroupForSession(
    clusterId: string,
    groupId: string,
    nodeId: string,
    leaseId: string,
  ): Promise<ReplicationGroupState | null> {
    const { namespace } = await this.connect()
    const result = await namespace
      .if(nodeSessionKey(clusterId, nodeId), 'Lease', '==', leaseId)
      .then(namespace.get(replicationGroupKey(clusterId, groupId)))
      .commit()
    if (!result.succeeded) throw new AuthorityError('This process no longer holds the node session', 'AUTHORITY_LOST')
    const kv = result.responses[0]?.response_range?.kvs[0]
    return kv
      ? parseGroupState(kv.value.toString(), { storeId: result.header.cluster_id, version: BigInt(kv.mod_revision) })
      : null
  }

  /** Returns the group's state, or null when etcd has no state for the group. */
  async getReplicationGroupState(clusterId: string, groupId: string): Promise<ReplicationGroupState | null> {
    const { groups } = await this.connect()
    return groups.getReplicationGroupState(clusterId, groupId)
  }

  /** Calls `watcher` with the new state after each change to the group, and returns a function that stops the watch. */
  async watchReplicationGroup(
    clusterId: string,
    groupId: string,
    watcher: ReplicationGroupWatcher,
  ): Promise<CoordinatorWatchDisposer> {
    const { groups } = await this.connect()
    return groups.watchReplicationGroup(clusterId, groupId, watcher)
  }

  /** Makes a node primary and advances the term, but only while the group is still at the term that the caller expects. */
  async compareAndAdvancePrimaryTerm(
    input: CompareAndAdvancePrimaryTermInput,
  ): Promise<CompareAndAdvancePrimaryTermResult> {
    const { groups } = await this.connect()
    return groups.compareAndAdvancePrimaryTerm(input)
  }

  /** Replaces the group's in-sync set with a subset of it, and can advance the durability point. */
  async updateInSyncSet(input: UpdateInSyncSetInput): Promise<ReplicationGroupState | null> {
    const { groups } = await this.connect()
    return groups.updateInSyncSet(input)
  }

  /** Adds one caught-up node to the in-sync set. */
  async admitNodeToInSyncSet(input: AdmitNodeToInSyncSetInput): Promise<ReplicationGroupState | null> {
    const { groups } = await this.connect()
    return groups.admitNodeToInSyncSet(input)
  }

  /** Sets or clears one node's draining, repairing, and faulted flags. */
  async updateNodeMaintenance(input: UpdateNodeMaintenanceInput): Promise<ReplicationGroupState | null> {
    const { groups } = await this.connect()
    return groups.updateNodeMaintenance(input)
  }

  /**
   * Returns the group state after a promotion. The coordinator promotes an eligible in-sync replica only while the
   * group has no primary or its primary is one of `excludeNodeIds`, and it returns the group unchanged once another
   * node holds primary duty. The method throws a `NoSafePrimaryError` when no replica qualifies.
   */
  async promoteEligibleReplica(input: PromoteEligibleReplicaInput): Promise<ReplicationGroupState> {
    const { groups } = await this.connect()
    return groups.promoteEligibleReplica(input)
  }

  /** Records one voter's newest history transaction while the group has no in-sync voter and no primary that can serve. */
  async recordHistoryTail(input: RecordHistoryTailInput): Promise<ReplicationGroupState | null> {
    const { namespace } = await this.connect()
    return recordEtcdHistoryTail(namespace, input)
  }

  /** Admits a takeover candidate to the in-sync set of a group that has no in-sync voter and no primary that can serve. */
  async admitTakeoverCandidate(input: AdmitTakeoverCandidateInput): Promise<ReplicationGroupState | null> {
    const { namespace } = await this.connect()
    return admitEtcdTakeoverCandidate(namespace, input)
  }

  /**
   * Opens the shared coordinator records for one cluster.
   *
   * @param clusterId - The cluster to open.
   * @returns The cluster's coordinator store.
   * @internal
   */
  async clusterStore(clusterId: string): Promise<EtcdClusterStore> {
    const { namespace } = await this.connect()
    const refresh = this.leases.refreshControllerSession.bind(this.leases, clusterId)
    return new EtcdClusterStore(namespace, clusterId, this.watchers, refresh, this.onWatcherError)
  }

  /**
   * Subscribes to keepalive confirmations and lease loss.
   *
   * @param id - The lease to observe.
   * @param contact - Receives a confirmation from the coordinator.
   * @param lost - Receives notice that the lease expired.
   * @returns A function that removes both listeners.
   * @public
   */
  observeLease(id: string, contact: () => void, lost: () => void): CoordinatorWatchDisposer {
    const entry = this.leases.get(id)
    if (!entry) throw new CoordinatorError('The coordinator has lost the lease')
    entry.lease.on('keepaliveSucceeded', contact).on('lost', lost)
    return () => {
      entry.lease.off('keepaliveSucceeded', contact).off('lost', lost)
    }
  }

  /** Stops every watch, revokes every lease that this coordinator granted, and closes the etcd client. */
  async close(): Promise<void> {
    await this.watchers.cancelAll()
    await this.leases.revokeAll()
    const connection = this.connection
    if (!connection) return
    const opened = await connection.catch(() => null)
    opened?.client.close()
  }

  private connect(): Promise<EtcdConnection> {
    if (!this.connection) {
      this.connection = loadEtcd3Module().then(
        ({ Etcd3, isRecoverableError }) => {
          const client = new Etcd3(toEtcdOptions(this.options, isRecoverableError))
          const namespace = client.namespace(normaliseKeyPrefix(this.options.keyPrefix))
          const groups = new EtcdGroupStore(namespace, this.watchers, this.onWatcherError)
          return { client, namespace, groups }
        },
        (err: unknown) => {
          this.connection = null
          throw err
        },
      )
    }
    return this.connection
  }
}

/**
 * Returns a new coordinator that stores its state in etcd.
 *
 * @param options - The etcd endpoints, key prefix, credentials, and timeouts.
 * @returns The coordinator, ready to pass to a replication engine.
 *
 * @public
 */
export function createEtcdCoordinator(options: EtcdClusterCoordinatorOptions): EtcdClusterCoordinator {
  return new EtcdClusterCoordinator(options)
}
