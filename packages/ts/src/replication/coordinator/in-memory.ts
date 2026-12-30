import { randomUUID } from 'node:crypto'
import { NoSafePrimaryError } from '../errors.js'
import {
  assertMemberFeatureLevels,
  assertRaiseFeatureLevelInput,
  nextFeatureLevelState,
} from './feature-level-rules.js'
import { prepareGroupOverwrite } from './group-overwrite.js'
import {
  assertNonEmpty,
  assertNonNegativeSeq,
  assertNonNegativeTerm,
  assertPositiveTtl,
  assertPrimaryInGroup,
  buildReplicationGroupState,
  cloneMetadata,
  cloneReplicationGroupState,
  MIN_AUTOMATIC_FAILOVER_VOTERS,
  nextAdmittedInSyncState,
  nextInSyncSetState,
  nextMaintenanceState,
  recordInSyncMajority,
} from './group-rules.js'
import {
  buildNodeSession,
  ControllerLeaseWatchers,
  cloneLease,
  cloneNodeSession,
  findLeaseIn,
  findPromotablePrimary,
  isLeaseLiveAt,
  liveLeaseAt,
  liveNodeIdsIn,
  movePrimary,
  NodeSessionWatchers,
  nodeSessionKey,
  ReplicationGroupWatchers,
  replicationGroupKey,
} from './in-memory-helpers.js'
import { nextHistoryTailState, nextTakeoverAdmissionState } from './takeover-rules.js'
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
  CoordinatorLease,
  CoordinatorNodeSession,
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
import { assertVoterChangeInput, nextAddVoterState, nextRemoveVoterState } from './voter-rules.js'

export interface InMemoryClusterCoordinatorOptions {
  now?: () => number
  idFactory?: () => string
  onWatcherError?: (error: Error) => void
}

export class InMemoryClusterCoordinator implements ClusterCoordinator {
  private readonly now: () => number
  private readonly idFactory: () => string
  private readonly onWatcherError: ((error: Error) => void) | undefined
  private readonly controllerLeases = new Map<string, CoordinatorLease>()
  private readonly nodeSessions = new Map<string, CoordinatorNodeSession>()
  private readonly replicationGroups = new Map<string, ReplicationGroupState>()
  private readonly replicationGroupWatchers = new ReplicationGroupWatchers()
  private readonly nodeSessionWatchers = new NodeSessionWatchers()
  private readonly controllerLeaseWatchers = new ControllerLeaseWatchers()
  private lastGroupStateVersion = 0n
  private readonly storeId = randomUUID()

  constructor(options: InMemoryClusterCoordinatorOptions = {}) {
    this.now = options.now ?? Date.now
    this.idFactory = options.idFactory ?? randomUUID
    this.onWatcherError = options.onWatcherError
  }

  async tryAcquireControllerLease(input: AcquireControllerLeaseInput): Promise<AcquireControllerLeaseResult> {
    assertNonEmpty(input.clusterId, 'clusterId')
    assertNonEmpty(input.holderId, 'holderId')
    assertPositiveTtl(input.ttlMs)

    const current = this.controllerLeases.get(input.clusterId)
    if (current && this.isLeaseLive(current)) {
      return { acquired: false, lease: cloneLease(current) }
    }

    const grantedAtMs = this.now()
    const lease: CoordinatorLease = {
      id: this.idFactory(),
      kind: 'controller',
      clusterId: input.clusterId,
      holderId: input.holderId,
      ttlMs: input.ttlMs,
      grantedAtMs,
      expiresAtMs: grantedAtMs + input.ttlMs,
      metadata: cloneMetadata(input.metadata),
    }
    this.controllerLeases.set(input.clusterId, lease)
    this.notifyControllerLeaseWatchers(input.clusterId)

    return { acquired: true, lease: cloneLease(lease) }
  }

  watchControllerLease(clusterId: string, watcher: ControllerLeaseWatcher): () => void {
    assertNonEmpty(clusterId, 'clusterId')
    const stop = this.controllerLeaseWatchers.add(clusterId, watcher)
    const held = this.liveControllerLease(clusterId)
    watcher(held === null ? null : cloneLease(held))
    return stop
  }

  async renewLease(leaseId: string, ttlMs: number): Promise<boolean> {
    assertNonEmpty(leaseId, 'leaseId')
    assertPositiveTtl(ttlMs)

    const lease = findLeaseIn(this.controllerLeases.values(), this.nodeSessions.values(), leaseId)
    if (!lease || !this.isLeaseLive(lease)) {
      return false
    }

    lease.ttlMs = ttlMs
    lease.expiresAtMs = this.now() + ttlMs
    return true
  }

  async releaseLease(leaseId: string): Promise<boolean> {
    assertNonEmpty(leaseId, 'leaseId')

    for (const [clusterId, lease] of this.controllerLeases) {
      if (lease.id === leaseId) {
        this.controllerLeases.delete(clusterId)
        this.notifyControllerLeaseWatchers(clusterId)
        return true
      }
    }

    for (const [key, session] of this.nodeSessions) {
      if (session.lease.id === leaseId) {
        this.nodeSessions.delete(key)
        this.notifyNodeSessionWatchers(session.clusterId)
        return true
      }
    }

    return false
  }

  async registerNodeSession(input: RegisterNodeSessionInput): Promise<CoordinatorNodeSession> {
    assertNonEmpty(input.clusterId, 'clusterId')
    assertNonEmpty(input.nodeId, 'nodeId')
    assertPositiveTtl(input.ttlMs)

    const session = buildNodeSession(input, this.idFactory(), this.now())
    this.nodeSessions.set(nodeSessionKey(input.clusterId, input.nodeId), session)
    this.notifyNodeSessionWatchers(input.clusterId)
    return cloneNodeSession(session)
  }

  async getLiveNodeSession(clusterId: string, nodeId: string): Promise<CoordinatorNodeSession | null> {
    assertNonEmpty(clusterId, 'clusterId')
    assertNonEmpty(nodeId, 'nodeId')

    const session = this.liveNodeSession(clusterId, nodeId)
    return session ? cloneNodeSession(session) : null
  }

  async deregisterNodeSession(clusterId: string, nodeId: string): Promise<void> {
    assertNonEmpty(clusterId, 'clusterId')
    assertNonEmpty(nodeId, 'nodeId')
    this.nodeSessions.delete(nodeSessionKey(clusterId, nodeId))
    this.notifyNodeSessionWatchers(clusterId)
  }

  watchNodeSessions(clusterId: string, watcher: NodeSessionWatcher): () => void {
    assertNonEmpty(clusterId, 'clusterId')
    const stop = this.nodeSessionWatchers.add(clusterId, watcher)
    watcher(this.liveNodeIds(clusterId))
    return stop
  }

  async setReplicationGroupState(input: SetReplicationGroupStateInput): Promise<ReplicationGroupState> {
    const current = this.replicationGroups.get(replicationGroupKey(input.clusterId, input.groupId)) ?? null
    const { state, membersToCheck } = prepareGroupOverwrite(input, current, this.now(), this.lastGroupStateVersion)
    assertMemberFeatureLevels(membersToCheck, state.featureLevel, id => this.liveNodeSession(input.clusterId, id))
    return this.storeGroup(state)
  }

  async createReplicationGroupState(input: SetReplicationGroupStateInput): Promise<CreateReplicationGroupStateResult> {
    const state = buildReplicationGroupState(input, this.now())
    const existing = this.replicationGroups.get(replicationGroupKey(input.clusterId, input.groupId))
    if (existing) {
      return { created: false, state: cloneReplicationGroupState(existing) }
    }
    return { created: true, state: this.storeGroup(state) }
  }

  private storeGroup(state: ReplicationGroupState): ReplicationGroupState {
    this.lastGroupStateVersion += 1n
    state.version = this.lastGroupStateVersion
    state.storeId = this.storeId
    this.replicationGroups.set(replicationGroupKey(state.clusterId, state.groupId), state)
    this.notifyReplicationGroupWatchers(state)
    return cloneReplicationGroupState(state)
  }

  async addVoter(input: AddVoterInput): Promise<VoterChangeResult> {
    assertVoterChangeInput(input)
    return this.transitionGroup(input.clusterId, input.groupId, state => nextAddVoterState(state, input, this.now()))
  }

  async removeVoter(input: RemoveVoterInput): Promise<VoterChangeResult> {
    assertVoterChangeInput(input)
    return this.transitionGroup(input.clusterId, input.groupId, state => nextRemoveVoterState(state, input, this.now()))
  }

  async getReplicationGroupState(clusterId: string, groupId: string): Promise<ReplicationGroupState | null> {
    assertNonEmpty(clusterId, 'clusterId')
    assertNonEmpty(groupId, 'groupId')
    const state = this.replicationGroups.get(replicationGroupKey(clusterId, groupId))
    return state ? cloneReplicationGroupState(state) : null
  }

  watchReplicationGroup(clusterId: string, groupId: string, watcher: ReplicationGroupWatcher): () => void {
    assertNonEmpty(clusterId, 'clusterId')
    assertNonEmpty(groupId, 'groupId')
    return this.replicationGroupWatchers.add(replicationGroupKey(clusterId, groupId), watcher)
  }

  async compareAndAdvancePrimaryTerm(
    input: CompareAndAdvancePrimaryTermInput,
  ): Promise<CompareAndAdvancePrimaryTermResult> {
    assertNonEmpty(input.clusterId, 'clusterId')
    assertNonEmpty(input.groupId, 'groupId')
    assertNonNegativeTerm(input.expectedPrimaryTerm)
    assertNonEmpty(input.nextPrimary.nodeId, 'nextPrimary.nodeId')

    const key = replicationGroupKey(input.clusterId, input.groupId)
    const state = this.replicationGroups.get(key)
    if (!state) {
      return { advanced: false, state: null }
    }
    if (state.primaryTerm !== input.expectedPrimaryTerm) {
      return { advanced: false, state: cloneReplicationGroupState(state) }
    }
    assertPrimaryInGroup(input.nextPrimary, state.votingDataBearingNodeIds)

    movePrimary(state, input.nextPrimary)
    state.updatedAtMs = this.now()
    return { advanced: true, state: this.storeGroup(recordInSyncMajority(state)) }
  }

  async updateInSyncSet(input: UpdateInSyncSetInput): Promise<ReplicationGroupState | null> {
    assertNonEmpty(input.clusterId, 'clusterId')
    assertNonEmpty(input.groupId, 'groupId')
    if (input.durabilityPointSeq !== undefined) {
      assertNonNegativeSeq(input.durabilityPointSeq, 'durabilityPointSeq')
    }
    return this.transitionGroup(input.clusterId, input.groupId, state =>
      nextInSyncSetState(state, input, this.now(), this.lastGroupStateVersion),
    ).state
  }

  async admitNodeToInSyncSet(input: AdmitNodeToInSyncSetInput): Promise<ReplicationGroupState | null> {
    assertNonEmpty(input.clusterId, 'clusterId')
    assertNonEmpty(input.groupId, 'groupId')
    assertNonEmpty(input.nodeId, 'nodeId')
    assertNonEmpty(input.sourceNodeId, 'sourceNodeId')
    assertNonNegativeSeq(input.appliedSeq, 'appliedSeq')

    return this.transitionGroup(input.clusterId, input.groupId, s => nextAdmittedInSyncState(s, input, this.now()))
      .state
  }

  async updateNodeMaintenance(input: UpdateNodeMaintenanceInput): Promise<ReplicationGroupState | null> {
    assertNonEmpty(input.clusterId, 'clusterId')
    assertNonEmpty(input.groupId, 'groupId')
    assertNonEmpty(input.nodeId, 'nodeId')

    return this.transitionGroup(input.clusterId, input.groupId, state => nextMaintenanceState(state, input, this.now()))
      .state
  }

  async raiseFeatureLevel(input: RaiseFeatureLevelInput): Promise<ReplicationGroupState | null> {
    assertRaiseFeatureLevelInput(input)
    const session = (id: string) => this.liveNodeSession(input.clusterId, id)
    const cluster = this.liveNodeIds(input.clusterId).flatMap(id => session(id) ?? [])
    return this.transitionGroup(input.clusterId, input.groupId, state =>
      nextFeatureLevelState(state, input, session, cluster, this.now(), this.lastGroupStateVersion),
    ).state
  }

  async promoteEligibleReplica(input: PromoteEligibleReplicaInput): Promise<ReplicationGroupState> {
    assertNonEmpty(input.clusterId, 'clusterId')
    assertNonEmpty(input.groupId, 'groupId')
    const excludedNodeIds = new Set(input.excludeNodeIds ?? [])
    const state = this.replicationGroups.get(replicationGroupKey(input.clusterId, input.groupId))
    if (!state) {
      throw new NoSafePrimaryError(`No replication group '${input.groupId}' is registered`)
    }
    if (state.votingDataBearingNodeIds.length < MIN_AUTOMATIC_FAILOVER_VOTERS) {
      throw new NoSafePrimaryError(
        `Automatic promotion requires at least ${MIN_AUTOMATIC_FAILOVER_VOTERS} voting data-bearing nodes`,
      )
    }
    if (state.currentPrimary && !excludedNodeIds.has(state.currentPrimary.nodeId)) {
      return cloneReplicationGroupState(state)
    }

    const nextPrimary = findPromotablePrimary(
      state,
      excludedNodeIds,
      nodeId => this.nodeSessions.get(nodeSessionKey(input.clusterId, nodeId)),
      this.now(),
    )
    if (!nextPrimary) {
      throw new NoSafePrimaryError(`No safe primary is available for replication group '${input.groupId}'`)
    }
    movePrimary(state, nextPrimary)
    state.updatedAtMs = this.now()
    return this.storeGroup(recordInSyncMajority(state))
  }

  async recordHistoryTail(input: RecordHistoryTailInput): Promise<ReplicationGroupState | null> {
    const lease = (id: string) => this.liveNodeSession(input.clusterId, id)?.lease.id
    return this.transitionGroup(input.clusterId, input.groupId, s => nextHistoryTailState(s, input, lease, this.now()))
      .state
  }

  async admitTakeoverCandidate(input: AdmitTakeoverCandidateInput): Promise<ReplicationGroupState | null> {
    const lease = (id: string) => this.liveNodeSession(input.clusterId, id)?.lease.id
    return this.transitionGroup(input.clusterId, input.groupId, s =>
      nextTakeoverAdmissionState(s, input, lease, this.now()),
    ).state
  }

  private transitionGroup(
    clusterId: string,
    groupId: string,
    transition: (state: ReplicationGroupState) => ReplicationGroupState,
  ): VoterChangeResult {
    const key = replicationGroupKey(clusterId, groupId)
    const state = this.replicationGroups.get(key)
    if (!state) {
      return { changed: false, state: null }
    }
    const next = recordInSyncMajority(transition(state))
    if (next === state) {
      return { changed: false, state: cloneReplicationGroupState(state) }
    }
    return { changed: true, state: this.storeGroup(next) }
  }

  private isLeaseLive(lease: CoordinatorLease): boolean {
    return isLeaseLiveAt(lease, this.now())
  }

  private liveNodeSession(clusterId: string, nodeId: string): CoordinatorNodeSession | null {
    const session = this.nodeSessions.get(nodeSessionKey(clusterId, nodeId))
    return session && this.isLeaseLive(session.lease) ? session : null
  }

  private liveNodeIds(clusterId: string): string[] {
    return liveNodeIdsIn(this.nodeSessions.values(), clusterId, this.now())
  }

  private liveControllerLease(clusterId: string): CoordinatorLease | null {
    return liveLeaseAt(this.controllerLeases.get(clusterId), this.now())
  }

  private notifyNodeSessionWatchers(clusterId: string): void {
    this.nodeSessionWatchers.notify(clusterId, this.liveNodeIds(clusterId), this.onWatcherError)
  }

  private notifyControllerLeaseWatchers(clusterId: string): void {
    this.controllerLeaseWatchers.notify(clusterId, this.liveControllerLease(clusterId), this.onWatcherError)
  }

  private notifyReplicationGroupWatchers(state: ReplicationGroupState): void {
    const key = replicationGroupKey(state.clusterId, state.groupId)
    this.replicationGroupWatchers.notify(key, state, this.onWatcherError)
  }
}
