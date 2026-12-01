import type { IKeyValue, Namespace } from 'etcd3'
import { AuthorityError, CoordinatorError } from '../errors.js'
import { ClusterRecords } from './cluster-records.js'
import { parseGroupState, serializeGroupState } from './etcd-codec.js'
import { replicationGroupKey } from './etcd-connection.js'
import { assertReadFromWatchedCluster, connectEtcdWatch, type EtcdWatchers, followEtcdCluster } from './etcd-watches.js'
import {
  assertNonEmpty,
  recordInSyncMajority,
  removeDisplacedPrimaryFromInSyncSet,
  SHARED_NODE_FEATURE_LEVEL,
} from './group-rules.js'
import type { CoordinatorWatchDisposer, ReplicationGroupState } from './types.js'

const RECORDS_PER_PAGE = 512
export const GROUPS_PER_AUTHORITY_READ = 126

export class EtcdClusterStore {
  private readonly ns: Namespace

  constructor(
    private readonly root: Namespace,
    readonly clusterId: string,
    private readonly watchers: EtcdWatchers,
    private readonly report?: (error: Error) => void,
  ) {
    assertNonEmpty(clusterId, 'clusterId')
    this.ns = root.namespace(`clusters/${encodeURIComponent(clusterId)}/`)
  }

  async list(): Promise<ClusterRecords> {
    let records: ClusterRecords | undefined
    let start = Buffer.from([0])
    for (;;) {
      const read = this.ns
        .getAll()
        .inRange({ start, end: Buffer.from([0]) })
        .limit(RECORDS_PER_PAGE)
        .sort('Key', 'Ascend')
      if (records) read.revision(records.revision.toString())
      const page = await read.exec()
      records ??= new ClusterRecords(page.header.cluster_id, BigInt(page.header.revision))
      if (page.header.cluster_id !== records.storeId)
        throw new CoordinatorError('The etcd cluster changed during a range read')
      for (const kv of page.kvs) records.update(kv.key.toString(), kv.value.toString(), BigInt(kv.mod_revision))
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
          const apply = (kv: IKeyValue, deleted: boolean) => {
            try {
              const group = records.update(
                kv.key.toString(),
                deleted ? null : kv.value.toString(),
                BigInt(kv.mod_revision),
              )
              change(records, group)
            } catch (error) {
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
  ): Promise<Map<string, ReplicationGroupState | null>> {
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
    return new Map(
      groupIds.map(id => {
        const state = records.groups.get(id)
        return [id, state ? records.effective(state) : null]
      }),
    )
  }

  async setDraining(nodeId: string, draining: boolean): Promise<void> {
    const key = 'maintenance/' + encodeURIComponent(nodeId)
    if (draining) await this.ns.put(key).value('draining')
    else await this.ns.delete().key(key)
  }

  async promote(
    records: ClusterRecords,
    group: ReplicationGroupState,
    target: string,
    controllerLease: string,
    controllerNode: string,
    controllerSession: string,
  ): Promise<boolean> {
    const key = 'groups/' + encodeURIComponent(group.groupId)
    const session = records.sessions.get(target)
    if (!session || group.inSyncSessionLeases?.[target] !== session.lease.id) return false
    const tx = this.ns
      .if('controller', 'Lease', '==', controllerLease)
      .and('nodes/' + encodeURIComponent(controllerNode), 'Lease', '==', controllerSession)
      .and(key, 'Mod', '==', group.version.toString())
      .and('nodes/' + encodeURIComponent(target), 'Lease', '==', session.lease.id)
      .and('maintenance/' + encodeURIComponent(target), 'Version', '==', 0)
    const previous = group.currentPrimary?.nodeId
    if (previous) {
      const id = encodeURIComponent(previous)
      const lease = records.sessions.get(previous)?.lease.id
      if (lease) tx.and('nodes/' + id, 'Lease', '==', lease)
      else tx.and('nodes/' + id, 'Version', '==', 0)
      tx.and('maintenance/' + id, 'Version', records.drains.has(previous) ? '>' : '==', 0)
    }
    const next = {
      ...group,
      currentPrimary: { nodeId: target, endpoint: session.endpoint },
      primaryTerm: group.primaryTerm + 1n,
      durabilityPointSeq: 0n,
      updatedAtMs: Date.now(),
      inSyncNodeIds: records.effective(group).inSyncNodeIds,
    }
    removeDisplacedPrimaryFromInSyncSet(next, previous, target)
    const recorded = recordInSyncMajority(next)
    if (recorded.inSyncMajorityTerm > group.inSyncMajorityTerm) {
      for (const id of next.inSyncNodeIds)
        tx.and('nodes/' + encodeURIComponent(id), 'Lease', '==', next.inSyncSessionLeases?.[id] ?? '')
    }
    return (await tx.then(this.ns.put(key).value(serializeGroupState(recorded))).commit()).succeeded
  }

  async moveGroup(groupId: string, destination: string): Promise<boolean> {
    assertNonEmpty(groupId, 'groupId')
    assertNonEmpty(destination, 'destination')
    const oldKey = replicationGroupKey(this.clusterId, groupId)
    const newKey = replicationGroupKey(destination, groupId)
    const read = await this.root.get(oldKey).exec()
    const kv = read.kvs[0]
    if (!kv) return false
    const state = parseGroupState(kv.value.toString(), {
      version: BigInt(kv.mod_revision),
      storeId: read.header.cluster_id,
    })
    const next = {
      ...state,
      clusterId: destination,
      featureLevel: SHARED_NODE_FEATURE_LEVEL,
      inSyncSessionLeases: {},
      inSyncNodeIds: [],
      updatedAtMs: Date.now(),
    }
    return (
      await this.root
        .if(oldKey, 'Mod', '==', kv.mod_revision)
        .and(newKey, 'Version', '==', 0)
        .then(this.root.put(newKey).value(serializeGroupState(next)), this.root.delete().key(oldKey))
        .commit()
    ).succeeded
  }
}
