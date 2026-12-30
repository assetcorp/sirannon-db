import type { IKeyValue, Namespace } from 'etcd3'
import { AuthorityError, CoordinatorError } from '../errors.js'
import { ClusterRecords } from './cluster-records.js'
import { serializeGroupState } from './etcd-codec.js'
import { nodeSessionKey, replicationGroupKey } from './etcd-connection.js'
import { compareMemberSessions, readGroupRecord } from './etcd-group-record.js'
import { assertReadFromWatchedCluster, connectEtcdWatch, type EtcdWatchers, followEtcdCluster } from './etcd-watches.js'
import { supportedFeatureLevel } from './feature-level-rules.js'
import {
  assertNonEmpty,
  groupMemberIds,
  recordInSyncMajority,
  removeDisplacedPrimaryFromInSyncSet,
  SHARED_NODE_FEATURE_LEVEL,
} from './group-rules.js'
import { replicatesPages } from './page-record.js'
import type { CoordinatorWatchDisposer, ReplicationGroupState } from './types.js'

const RECORDS_PER_PAGE = 512
export const GROUPS_PER_AUTHORITY_READ = 126
type Promotion = (tx: ReturnType<Namespace['if']>) => ReturnType<Namespace['put']>

export class EtcdClusterStore {
  private readonly ns: Namespace
  private readonly watched = new WeakSet<ClusterRecords>()

  constructor(
    private readonly root: Namespace,
    readonly clusterId: string,
    private readonly watchers: EtcdWatchers,
    readonly refreshControllerSession: (nodeId: string, sessionId: string, controllerId: string) => Promise<void>,
    private readonly report?: (error: Error) => void,
  ) {
    assertNonEmpty(clusterId, 'clusterId')
    this.ns = root.namespace(`clusters/${encodeURIComponent(clusterId)}/`)
  }

  async list(prefix: '' | 'nodes/' = '', current?: ClusterRecords | null): Promise<ClusterRecords> {
    const namespace = prefix ? this.ns.namespace(prefix) : this.ns
    let records: ClusterRecords | undefined
    let start = Buffer.from([0])
    for (;;) {
      const read = namespace
        .getAll()
        .inRange({ start, end: Buffer.from([0]) })
        .limit(RECORDS_PER_PAGE)
        .sort('Key', 'Ascend')
      if (records) read.revision(records.revision.toString())
      const page = await read.exec()
      if (
        !prefix &&
        current &&
        this.watched.has(current) &&
        page.header.cluster_id === current.storeId &&
        current.revision >= BigInt(page.header.revision)
      )
        return current
      records ??= new ClusterRecords(page.header.cluster_id, BigInt(page.header.revision))
      if (page.header.cluster_id !== records.storeId)
        throw new CoordinatorError('The etcd cluster changed during a range read')
      for (const kv of page.kvs)
        records.update(prefix + kv.key.toString(), kv.value.toString(), BigInt(kv.mod_revision))
      const last = page.kvs.at(-1)
      if (!page.more || !last) return records
      start = Buffer.concat([last.key, Buffer.from([0])])
    }
  }

  watch(change: (records: ClusterRecords, groupId?: string) => void): Promise<CoordinatorWatchDisposer> {
    return followEtcdCluster(
      async () => {
        const records = await this.list()
        const opened = await connectEtcdWatch(
          this.ns
            .watch()
            .prefix('')
            .startRevision((records.revision + 1n).toString()),
        )
        try {
          assertReadFromWatchedCluster(opened, records.storeId)
          this.watched.add(records)
          const apply = (kv: IKeyValue, deleted: boolean) => {
            try {
              const group = records.update(
                kv.key.toString(),
                deleted ? null : kv.value.toString(),
                BigInt(kv.mod_revision),
              )
              change(records, group)
            } catch (error) {
              this.watched.delete(records)
              this.report?.(error instanceof Error ? error : new Error(String(error)))
            }
          }
          opened.watcher.on('put', kv => apply(kv, false))
          opened.watcher.on('delete', kv => apply(kv, true))
          opened.watcher.on('connected', () => {
            opened.connectedClusterId = ''
          })
          change(records)
          return opened
        } catch (error) {
          await opened.watcher.cancel()
          throw error
        }
      },
      this.watchers,
      this.report,
    )
  }

  async readAuthority(
    groupIds: string[],
    nodeId: string,
    leaseId: string,
  ): Promise<{ storeId: string; states: Map<string, ReplicationGroupState | null> }> {
    if (groupIds.length > GROUPS_PER_AUTHORITY_READ)
      throw new RangeError('Authority read exceeds the etcd transaction limit')
    const requests = [
      this.ns.getAll().prefix('nodes/'),
      this.ns.getAll().prefix('maintenance/'),
      ...groupIds.map(id => this.ns.get('groups/' + encodeURIComponent(id))),
    ]
    const result = await this.ns.kv.txn({ success: await Promise.all(requests.map(read => read.op())) })
    const records = new ClusterRecords(result.header.cluster_id, BigInt(result.header.revision))
    for (const reply of result.responses) {
      for (const kv of reply.response_range?.kvs ?? []) {
        records.update(kv.key.subarray(this.ns.prefix.length).toString(), kv.value.toString(), BigInt(kv.mod_revision))
      }
    }
    if (records.sessions.get(nodeId)?.lease.id !== leaseId)
      throw new AuthorityError('This process no longer holds the node session', 'AUTHORITY_LOST')
    const states = new Map(
      groupIds.map(id => {
        const state = records.groups.get(id)
        return [id, state ? records.effective(state) : null]
      }),
    )
    return { storeId: records.storeId, states }
  }

  async setStopping(nodeId: string, leaseId: string | null): Promise<bigint> {
    const key = 'stopping/' + encodeURIComponent(nodeId)
    const result = leaseId
      ? await this.ns.put(key).value('stopping').lease(leaseId).exec()
      : await this.ns.delete().key(key).exec()
    return BigInt(result.header.revision)
  }

  async setDraining(nodeId: string, draining: boolean): Promise<void> {
    const key = 'maintenance/' + encodeURIComponent(nodeId)
    if (draining) await this.ns.put(key).value('draining')
    else await this.ns.delete().key(key)
  }

  async promote(
    records: ClusterRecords,
    groups: { group: ReplicationGroupState; target: string }[],
    controllerLease: string,
    controllerNode: string,
    controllerSession: string,
  ): Promise<void> {
    const changes: Promotion[] = []
    for (const { group, target } of groups) {
      const change = this.preparePromotion(records, group, target)
      if (change) changes.push(change)
    }
    const commit = async (batch: Promotion[]): Promise<void> => {
      if (!batch.length) return
      const tx = this.ns
        .if('controller', 'Lease', '==', controllerLease)
        .and('nodes/' + encodeURIComponent(controllerNode), 'Lease', '==', controllerSession)
      try {
        const result = await tx.then(...batch.map(change => change(tx))).commit()
        if (result.succeeded || batch.length === 1) return
      } catch (error) {
        if (
          batch.length === 1 ||
          !(error instanceof Error) ||
          !/too many operations|request is too large/i.test(error.message)
        )
          throw error
      }
      const middle = Math.floor(batch.length / 2)
      await Promise.all([commit(batch.slice(0, middle)), commit(batch.slice(middle))])
    }
    await commit(changes)
  }

  private preparePromotion(
    records: ClusterRecords,
    group: ReplicationGroupState,
    target: string,
  ): Promotion | undefined {
    const key = 'groups/' + encodeURIComponent(group.groupId)
    const session = records.sessions.get(target)
    if (group.retiredToClusterId !== undefined || !session || group.inSyncSessionLeases?.[target] !== session.lease.id)
      return
    const previous = group.currentPrimary?.nodeId
    const lease = previous && records.sessions.get(previous)?.lease.id
    const drained = previous && records.drains.has(previous)
    const next = {
      ...group,
      currentPrimary: { nodeId: target, endpoint: session.endpoint },
      primaryTerm: group.primaryTerm + 1n,
      durabilityPointSeq: replicatesPages(group) ? group.durabilityPointSeq : 0n,
      updatedAtMs: Date.now(),
      inSyncNodeIds: records.effective(group).inSyncNodeIds,
    }
    delete next.pageUpgrade
    removeDisplacedPrimaryFromInSyncSet(next, previous, target)
    const recorded = recordInSyncMajority(next)
    return tx => {
      tx.and(key, 'Mod', '==', group.version.toString())
        .and('nodes/' + encodeURIComponent(target), 'Lease', '==', session.lease.id)
        .and('maintenance/' + encodeURIComponent(target), 'Version', '==', 0)
        .and('stopping/' + encodeURIComponent(target), 'Version', '==', 0)
      if (previous) {
        const id = encodeURIComponent(previous)
        if (lease) tx.and('nodes/' + id, 'Lease', '==', lease)
        else tx.and('nodes/' + id, 'Version', '==', 0)
        tx.and('maintenance/' + id, 'Version', drained ? '>' : '==', 0)
      }
      if (recorded.inSyncMajorityTerm > group.inSyncMajorityTerm) {
        for (const id of next.inSyncNodeIds)
          tx.and('nodes/' + encodeURIComponent(id), 'Lease', '==', next.inSyncSessionLeases?.[id] ?? '')
      }
      return this.ns.put(key).value(serializeGroupState(recorded))
    }
  }

  async moveGroup(groupId: string, destination: string): Promise<boolean> {
    assertNonEmpty(groupId, 'groupId')
    assertNonEmpty(destination, 'destination')
    const oldKey = replicationGroupKey(this.clusterId, groupId)
    const newKey = replicationGroupKey(destination, groupId)
    if (oldKey === newKey) return false
    const record = await readGroupRecord(this.root, oldKey)
    if (!record) return false
    const { state } = record
    if (
      state.retiredToClusterId !== undefined ||
      !state.votingDataBearingNodeIds.length ||
      state.featureLevel > SHARED_NODE_FEATURE_LEVEL
    )
      return false
    const compare = this.root.if(oldKey, 'Mod', '==', state.version.toString()).and(newKey, 'Version', '==', 0)
    const members = groupMemberIds(state)
    const sessions = await compareMemberSessions(this.root, destination, members, compare)
    for (const id of members) {
      const session = sessions.get(id)
      if (!session || supportedFeatureLevel(session) < SHARED_NODE_FEATURE_LEVEL) return false
      compare.and(nodeSessionKey(this.clusterId, id), 'Version', '==', 0)
    }
    const next = {
      ...state,
      clusterId: destination,
      featureLevel: Math.max(state.featureLevel, SHARED_NODE_FEATURE_LEVEL),
      inSyncMajorityTerm: state.inSyncMajorityTerm > state.primaryTerm ? state.inSyncMajorityTerm : state.primaryTerm,
      updatedAtMs: Date.now(),
    }
    const retired = {
      ...next,
      clusterId: this.clusterId,
      retiredToClusterId: destination,
      currentPrimary: null,
      inSyncNodeIds: [],
      inSyncSessionLeases: {},
    }
    return (
      await compare
        .then(
          this.root.put(newKey).value(serializeGroupState(next)),
          this.root.put(oldKey).value(serializeGroupState(retired)),
        )
        .commit()
    ).succeeded
  }
}
