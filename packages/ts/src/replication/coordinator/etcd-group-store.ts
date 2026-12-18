import type { ICompare, Namespace } from 'etcd3'
import { CoordinatorError, NoSafePrimaryError } from '../errors.js'
import { parseGroupState, parseNodeSession, serializeGroupState } from './etcd-codec.js'
import { nodeSessionKey, replicationGroupKey } from './etcd-connection.js'
import {
  assertActiveGroup,
  compareMemberSessions,
  firstPagePosition,
  overwriteGroupRecord,
  readGroupRecord,
} from './etcd-group-record.js'
import { proveInSyncMajority } from './etcd-majority.js'
import { commitGroupPut, readFencedClusterSessions, storedAt } from './etcd-session-fence.js'
import { assertReadFromWatchedCluster, connectEtcdWatch, type EtcdWatchers, followEtcdCluster } from './etcd-watches.js'
import { assertRaiseFeatureLevelInput, nextFeatureLevelState } from './feature-level-rules.js'
import {
  assertNonEmpty,
  assertNonNegativeSeq,
  assertNonNegativeTerm,
  assertPrimaryInGroup,
  buildReplicationGroupState,
  cloneReplicationGroupState,
  groupMemberIds,
  isEligiblePromotionSession,
  MIN_AUTOMATIC_FAILOVER_VOTERS,
  nextAdmittedInSyncState,
  nextInSyncSetState,
  nextMaintenanceState,
  normaliseNodeIds,
  PAGE_FEATURE_LEVEL,
  removeDisplacedPrimaryFromInSyncSet,
  SHARED_NODE_FEATURE_LEVEL,
} from './group-rules.js'
import type {
  AddVoterInput,
  AdmitNodeToInSyncSetInput,
  CompareAndAdvancePrimaryTermInput,
  CompareAndAdvancePrimaryTermResult,
  CoordinatorNodeSession,
  CoordinatorWatchDisposer,
  CreateReplicationGroupStateResult,
  PromoteEligibleReplicaInput,
  RaiseFeatureLevelInput,
  RemoveVoterInput,
  ReplicationGroupState,
  ReplicationGroupWatcher,
  SetReplicationGroupStateInput,
  UpdateInSyncSetInput,
  UpdateNodeMaintenanceInput,
  VoterChangeResult,
} from './types.js'
import { assertVoterChangeInput, nextAddVoterState, nextRemoveVoterState } from './voter-rules.js'

const MAX_CAS_ATTEMPTS = 5
const MAX_PROMOTION_ATTEMPTS = 3

interface GroupTransitionResult {
  changed: boolean
  state: ReplicationGroupState | null
}

/**
 * Stores the replication group state in etcd for the etcd coordinator.
 * {@link EtcdGroupStore.setReplicationGroupState} overwrites the stored value.
 * {@link EtcdGroupStore.createReplicationGroupState} writes only where etcd
 * holds no value. Every other write commits only if the stored value still
 * matches, byte for byte, the value that the store fetched first, so that two
 * controllers that update one group at the same time cannot overwrite each
 * other. When etcd refuses an in-sync, admission, maintenance, or voter update,
 * the store fetches the new state and tries again, up to five times, before it
 * throws a `CoordinatorError`.
 * {@link EtcdGroupStore.compareAndAdvancePrimaryTerm} returns the new state to
 * its caller without a retry.
 */
export class EtcdGroupStore {
  constructor(
    private readonly namespace: Namespace,
    private readonly watchers: EtcdWatchers,
    private readonly onWatcherError: ((error: Error) => void) | undefined,
  ) {}

  async setReplicationGroupState(input: SetReplicationGroupStateInput): Promise<ReplicationGroupState> {
    const { state, response } = await overwriteGroupRecord(this.namespace, input)
    return storedAt(state, response)
  }

  async createReplicationGroupState(input: SetReplicationGroupStateInput): Promise<CreateReplicationGroupStateResult> {
    const key = replicationGroupKey(input.clusterId, input.groupId)
    const tx = this.namespace.if(key, 'Create', '==', 0)
    const fences: ICompare[] = []
    const base = await firstPagePosition(this.namespace, input, tx, fences)
    const candidate = buildReplicationGroupState(input, Date.now(), base)
    const state = await proveInSyncMajority(this.namespace, tx, candidate, input.inSyncMajorityTerm ?? 0n)
    const result = await commitGroupPut(this.namespace, tx, key, serializeGroupState(state), fences)
    if (result) {
      return { created: true, state: storedAt(state, result) }
    }
    const existing = await this.getReplicationGroupState(input.clusterId, input.groupId)
    if (!existing && fences.length)
      throw new CoordinatorError(`A node session registered while the coordinator created group '${input.groupId}'`)
    return { created: false, state: existing }
  }

  async addVoter(input: AddVoterInput): Promise<VoterChangeResult> {
    assertVoterChangeInput(input)
    return this.transitionGroupState(input.clusterId, input.groupId, state =>
      nextAddVoterState(state, input, Date.now()),
    )
  }

  async removeVoter(input: RemoveVoterInput): Promise<VoterChangeResult> {
    assertVoterChangeInput(input)
    return this.transitionGroupState(input.clusterId, input.groupId, state =>
      nextRemoveVoterState(state, input, Date.now()),
    )
  }

  async raiseFeatureLevel(input: RaiseFeatureLevelInput): Promise<ReplicationGroupState | null> {
    assertRaiseFeatureLevelInput(input)
    return (
      await this.transitionGroupState(input.clusterId, input.groupId, async (state, compare, fences) => {
        if (state.featureLevel === input.featureLevel) return state
        const sessions = await compareMemberSessions(this.namespace, input.clusterId, groupMemberIds(state), compare)
        const cluster =
          input.featureLevel === PAGE_FEATURE_LEVEL
            ? await readFencedClusterSessions(this.namespace, input.clusterId, fences)
            : []
        return nextFeatureLevelState(state, input, id => sessions.get(id) ?? null, cluster, Date.now())
      })
    ).state
  }

  async getReplicationGroupState(clusterId: string, groupId: string): Promise<ReplicationGroupState | null> {
    assertNonEmpty(clusterId, 'clusterId')
    assertNonEmpty(groupId, 'groupId')
    return (await this.readGroupRecord(replicationGroupKey(clusterId, groupId)))?.state ?? null
  }

  async watchReplicationGroup(
    clusterId: string,
    groupId: string,
    watcher: ReplicationGroupWatcher,
  ): Promise<CoordinatorWatchDisposer> {
    assertNonEmpty(clusterId, 'clusterId')
    assertNonEmpty(groupId, 'groupId')
    const key = replicationGroupKey(clusterId, groupId)
    const report = (read: () => ReplicationGroupState): void => {
      try {
        watcher(read())
      } catch (err: unknown) {
        this.onWatcherError?.(err instanceof Error ? err : new Error(String(err)))
      }
    }
    return followEtcdCluster(
      async reopening => {
        const opened = await connectEtcdWatch(this.namespace.watch().key(key))
        opened.watcher.on('put', kv => {
          const stamp = { version: BigInt(kv.mod_revision), storeId: opened.clusterId }
          report(() => parseGroupState(kv.value.toString('utf8'), stamp))
        })
        opened.watcher.on('error', err => {
          this.onWatcherError?.(err instanceof Error ? err : new Error(String(err)))
        })
        if (!reopening) return opened
        try {
          const stored = await this.readGroupRecord(key)
          if (stored) {
            assertReadFromWatchedCluster(opened, stored.state.storeId)
            report(() => stored.state)
          }
        } catch (err: unknown) {
          await opened.watcher.cancel().catch(() => undefined)
          throw err
        }
        return opened
      },
      this.watchers,
      this.onWatcherError,
    )
  }

  async compareAndAdvancePrimaryTerm(
    input: CompareAndAdvancePrimaryTermInput,
  ): Promise<CompareAndAdvancePrimaryTermResult> {
    assertNonEmpty(input.clusterId, 'clusterId')
    assertNonEmpty(input.groupId, 'groupId')
    assertNonNegativeTerm(input.expectedPrimaryTerm)
    assertNonEmpty(input.nextPrimary.nodeId, 'nextPrimary.nodeId')

    const key = replicationGroupKey(input.clusterId, input.groupId)
    const stored = await this.readGroupRecord(key)
    if (!stored) {
      return { advanced: false, state: null }
    }
    const { raw: currentRaw, state: current } = stored
    assertActiveGroup(current)
    if (current.primaryTerm !== input.expectedPrimaryTerm) {
      return { advanced: false, state: current }
    }
    assertPrimaryInGroup(input.nextPrimary, current.votingDataBearingNodeIds)

    const next: ReplicationGroupState = {
      ...current,
      currentPrimary: { ...input.nextPrimary },
      primaryTerm: current.primaryTerm + 1n,
      durabilityPointSeq: current.featureLevel >= PAGE_FEATURE_LEVEL ? current.durabilityPointSeq : 0n,
      updatedAtMs: Date.now(),
    }
    delete next.pageUpgrade
    removeDisplacedPrimaryFromInSyncSet(next, current.currentPrimary?.nodeId, input.nextPrimary.nodeId)
    if (input.sessionLeaseId && current.currentPrimary?.nodeId === input.nextPrimary.nodeId) {
      next.inSyncSessionLeases = { ...current.inSyncSessionLeases, [input.nextPrimary.nodeId]: input.sessionLeaseId }
      next.inSyncNodeIds = [...new Set([...next.inSyncNodeIds, input.nextPrimary.nodeId])]
    }
    const compare = this.namespace.if(key, 'Value', '==', currentRaw)
    if (input.sessionLeaseId)
      compare.and(nodeSessionKey(input.clusterId, input.nextPrimary.nodeId), 'Lease', '==', input.sessionLeaseId)
    if (next.featureLevel >= SHARED_NODE_FEATURE_LEVEL && current.currentPrimary?.nodeId !== input.nextPrimary.nodeId) {
      const id = input.nextPrimary.nodeId
      const binding = current.inSyncSessionLeases?.[id]
      if (
        !binding ||
        !current.inSyncNodeIds.includes(id) ||
        current.drainingNodeIds.includes(id) ||
        current.faultedNodeIds.includes(id) ||
        current.repairingNodeIds.includes(id)
      )
        return { advanced: false, state: current }
      compare
        .and(nodeSessionKey(input.clusterId, id), 'Lease', '==', binding)
        .and(
          'clusters/' + encodeURIComponent(input.clusterId) + '/maintenance/' + encodeURIComponent(id),
          'Version',
          '==',
          0,
        )
        .and(
          'clusters/' + encodeURIComponent(input.clusterId) + '/stopping/' + encodeURIComponent(id),
          'Version',
          '==',
          0,
        )
    }
    const nextRaw = serializeGroupState(
      await proveInSyncMajority(this.namespace, compare, next, current.inSyncMajorityTerm),
    )
    const result = await compare.then(this.namespace.put(key).value(nextRaw)).commit()
    if (result.succeeded) {
      return {
        advanced: true,
        state: parseGroupState(nextRaw, {
          version: BigInt(result.header.revision),
          storeId: result.header.cluster_id,
        }),
      }
    }

    return { advanced: false, state: await this.getReplicationGroupState(input.clusterId, input.groupId) }
  }

  async updateInSyncSet(input: UpdateInSyncSetInput): Promise<ReplicationGroupState | null> {
    assertNonEmpty(input.clusterId, 'clusterId')
    assertNonEmpty(input.groupId, 'groupId')
    if (input.durabilityPointSeq !== undefined) {
      assertNonNegativeSeq(input.durabilityPointSeq, 'durabilityPointSeq')
    }
    normaliseNodeIds(input.inSyncNodeIds, 'inSyncNodeIds')

    return this.updateGroupStateWithRetry(input.clusterId, input.groupId, state =>
      nextInSyncSetState(state, input, Date.now()),
    )
  }

  async admitNodeToInSyncSet(input: AdmitNodeToInSyncSetInput): Promise<ReplicationGroupState | null> {
    assertNonEmpty(input.clusterId, 'clusterId')
    assertNonEmpty(input.groupId, 'groupId')
    assertNonEmpty(input.nodeId, 'nodeId')
    assertNonEmpty(input.sourceNodeId, 'sourceNodeId')
    assertNonNegativeSeq(input.appliedSeq, 'appliedSeq')

    return (
      await this.transitionGroupState(
        input.clusterId,
        input.groupId,
        state => nextAdmittedInSyncState(state, input, Date.now()),
        input,
      )
    ).state
  }

  async updateNodeMaintenance(input: UpdateNodeMaintenanceInput): Promise<ReplicationGroupState | null> {
    assertNonEmpty(input.clusterId, 'clusterId')
    assertNonEmpty(input.groupId, 'groupId')
    assertNonEmpty(input.nodeId, 'nodeId')

    return this.updateGroupStateWithRetry(input.clusterId, input.groupId, state =>
      nextMaintenanceState(state, input, Date.now()),
    )
  }

  async promoteEligibleReplica(input: PromoteEligibleReplicaInput): Promise<ReplicationGroupState> {
    assertNonEmpty(input.clusterId, 'clusterId')
    assertNonEmpty(input.groupId, 'groupId')
    const excludedNodeIds = new Set(input.excludeNodeIds ?? [])

    for (let attempt = 0; attempt < MAX_PROMOTION_ATTEMPTS; attempt++) {
      const state = await this.getReplicationGroupState(input.clusterId, input.groupId)
      if (!state) {
        throw new NoSafePrimaryError(`No replication group '${input.groupId}' is registered`)
      }
      if (state.votingDataBearingNodeIds.length < MIN_AUTOMATIC_FAILOVER_VOTERS) {
        throw new NoSafePrimaryError(
          `Automatic promotion requires at least ${MIN_AUTOMATIC_FAILOVER_VOTERS} voting data-bearing nodes`,
        )
      }
      if (state.currentPrimary && !excludedNodeIds.has(state.currentPrimary.nodeId)) {
        return state
      }

      for (const nodeId of state.votingDataBearingNodeIds) {
        if (nodeId === state.currentPrimary?.nodeId || excludedNodeIds.has(nodeId)) {
          continue
        }
        const session = await this.getLiveNodeSession(input.clusterId, nodeId)
        if (!isEligiblePromotionSession(state, nodeId, session)) {
          continue
        }
        const advanced = await this.compareAndAdvancePrimaryTerm({
          clusterId: input.clusterId,
          groupId: input.groupId,
          expectedPrimaryTerm: state.primaryTerm,
          nextPrimary: session.endpoint ? { nodeId, endpoint: session.endpoint } : { nodeId },
        })
        if (advanced.advanced && advanced.state) {
          return advanced.state
        }
      }
    }

    throw new NoSafePrimaryError(`No safe primary is available for replication group '${input.groupId}'`)
  }

  private async getLiveNodeSession(clusterId: string, nodeId: string): Promise<CoordinatorNodeSession | null> {
    const value = await this.namespace.get(nodeSessionKey(clusterId, nodeId)).string()
    return value ? parseNodeSession(value) : null
  }

  private async updateGroupStateWithRetry(
    clusterId: string,
    groupId: string,
    mutate: (state: ReplicationGroupState) => ReplicationGroupState,
  ): Promise<ReplicationGroupState | null> {
    return (await this.transitionGroupState(clusterId, groupId, mutate)).state
  }

  private async transitionGroupState(
    clusterId: string,
    groupId: string,
    mutate: (
      state: ReplicationGroupState,
      compare: ReturnType<Namespace['if']>,
      fences: ICompare[],
    ) => ReplicationGroupState | Promise<ReplicationGroupState>,
    admission?: AdmitNodeToInSyncSetInput,
  ): Promise<GroupTransitionResult> {
    const key = replicationGroupKey(clusterId, groupId)
    for (let attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
      const stored = await this.readGroupRecord(key)
      if (!stored) {
        return { changed: false, state: null }
      }
      const { state } = stored
      assertActiveGroup(state)
      const compare = this.namespace.if(key, 'Mod', '==', state.version.toString())
      const fences: ICompare[] = []
      const changed = await mutate(state, compare, fences)
      const next =
        changed.featureLevel > state.featureLevel
          ? changed
          : await proveInSyncMajority(this.namespace, compare, changed, state.inSyncMajorityTerm)
      if (next === state) {
        return { changed: false, state: cloneReplicationGroupState(state) }
      }
      if (admission?.sessionLeaseId)
        compare.and(nodeSessionKey(clusterId, admission.nodeId), 'Lease', '==', admission.sessionLeaseId)
      if (admission?.sourceSessionLeaseId)
        compare.and(nodeSessionKey(clusterId, admission.sourceNodeId), 'Lease', '==', admission.sourceSessionLeaseId)
      const result = await commitGroupPut(this.namespace, compare, key, serializeGroupState(next), fences)
      if (result) {
        return { changed: true, state: storedAt(next, result) }
      }
    }
    throw new CoordinatorError(`Failed to update replication group '${groupId}' after concurrent coordinator writes`)
  }

  private readGroupRecord(key: string) {
    return readGroupRecord(this.namespace, key)
  }
}
