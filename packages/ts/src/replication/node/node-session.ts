import { setTimeout as delay } from 'node:timers/promises'
import type { WriteGate } from '../../core/worker/gate.js'
import type { ClusterRecords } from '../coordinator/cluster-records.js'
import type { EtcdClusterCoordinator } from '../coordinator/etcd.js'
import { type EtcdClusterStore, GROUPS_PER_AUTHORITY_READ } from '../coordinator/etcd-cluster-store.js'
import { FIRST_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import type { CoordinatorWatchDisposer, RegisterNodeSessionInput, ReplicationGroupState } from '../coordinator/types.js'
import { applyCoordinatorState, noteCoordinatorContact } from '../engine/coordinator-authority.js'
import type { ReplicationEngine } from '../engine/engine.js'
import { applyCoordinatorRestartRules } from '../engine/local-membership.js'
import { beginRestartProof } from '../engine/restart-proof.js'
import type { CoordinatorControllerConfig } from '../types.js'
import { AuthorityReads } from './authority-reads.js'
import type { BackupLimit } from './backup-limit.js'
import { ClusterController } from './cluster-controller.js'
import { GroupSchedule } from './group-schedule.js'

const STOPPING_VIEW_POLL_MS = 10

interface AttachedGroup {
  engine: ReplicationEngine
  changed: (state: ReplicationGroupState) => void
}

export class NodeSession {
  readonly schedule = new GroupSchedule(1000, 20)
  readonly authority: AuthorityReads
  readonly controller: ClusterController
  peerLost?: (groupId: string, peer: string) => void
  poolChanged?: (groupId?: string) => void
  idleChanged?: (groupId?: string) => void
  records: ClusterRecords | null = null
  lease: string | null = null
  private readonly groups = new Map<string, AttachedGroup>()
  private readonly recent = new Set<string>()
  private peakAttached = 0
  private disposeWatch: CoordinatorWatchDisposer | undefined
  private disposeContact: CoordinatorWatchDisposer | undefined
  private timer: ReturnType<typeof setInterval> | undefined
  private restoring: Promise<void> | null = null
  private needsMembershipRead = false
  private storedRegistration?: RegisterNodeSessionInput
  private levelBeforeLowering?: number
  private stopped = false
  private checkingSession = false
  private stoppingMarked = false
  private stoppingWrite: Promise<unknown> = Promise.resolve()
  private readonly pendingProofs = new Set<string>()
  private readonly retryProofs = new Set<string>()
  private readonly proving = new Map<string, Promise<void>>()

  constructor(
    readonly store: EtcdClusterStore,
    readonly coordinator: EtcdClusterCoordinator,
    private registration: RegisterNodeSessionInput,
    controller: CoordinatorControllerConfig,
    private readonly report: (error: unknown) => void,
    private readonly updatePeers: (sessions: ClusterRecords) => void,
    readonly writes: WriteGate,
    readonly backups: BackupLimit,
  ) {
    this.authority = new AuthorityReads(store, registration.nodeId, () => this.lease)
    this.controller = new ClusterController(
      store,
      coordinator,
      controller.holderId ?? registration.nodeId,
      registration.nodeId,
      () => this.liveLease,
      registration.ttlMs,
      controller,
      report,
      () => [...this.groups.keys(), ...this.recent],
    )
  }

  get liveLease(): string | null {
    return this.lease && this.records?.sessions.get(this.registration.nodeId)?.lease.id === this.lease
      ? this.lease
      : null
  }

  get featureLevel(): number {
    return this.levelBeforeLowering ?? this.registration.featureLevel ?? FIRST_FEATURE_LEVEL
  }

  /**
   * Registers a lower feature level, and restores the current level unless the caller confirms the lower one. The
   * session reports the current level to this node until the confirmation.
   *
   * @param featureLevel - The lower level.
   * @param confirm - Returns whether the node can keep the lower level that the coordinator has stored.
   * @returns True once the node keeps the lower level, and false once it has restored the current one.
   * @throws CoordinatorError when the coordinator cannot store or confirm the level, after which the session registers
   * the current level again.
   * @internal
   */
  async lowerFeatureLevel(featureLevel: number, confirm: () => Promise<boolean>): Promise<boolean> {
    const current = this.featureLevel
    this.levelBeforeLowering = current
    let confirmed = false
    try {
      await this.supportFeatureLevel(featureLevel)
      confirmed = await confirm()
    } finally {
      if (!confirmed) this.registration = { ...this.registration, featureLevel: current }
      this.levelBeforeLowering = undefined
    }
    if (!confirmed) await this.storeFeatureLevel()
    return confirmed
  }

  /**
   * Registers the highest feature level that the node supports, and keeps the session's lease.
   *
   * @param featureLevel - The level that the driver of the node's databases supports.
   * @returns A promise that settles once the coordinator stores the level. While the node holds no session, the promise
   * settles at once, and the node's next session registers the level.
   * @throws CoordinatorError when the session changes on every attempt.
   * @internal
   */
  async supportFeatureLevel(featureLevel: number): Promise<void> {
    if (featureLevel !== this.registration.featureLevel || this.registration.metadata)
      this.registration = { ...this.registration, featureLevel, metadata: undefined }
    await this.storeFeatureLevel()
  }

  private async storeFeatureLevel(): Promise<void> {
    const { registration } = this
    if (!this.lease || registration.featureLevel === undefined || registration === this.storedRegistration) return
    if (await this.coordinator.updateSessionFeatureLevel(this.lease, registration.featureLevel))
      this.storedRegistration = registration
  }

  async start(interval: number): Promise<void> {
    await this.register()
    this.disposeWatch = await this.store.watch((view, id) => this.changed(view, id))
    this.timer = setInterval(() => {
      if (!this.restoring) {
        const recovery = this.retryRegistration()
        if (recovery)
          this.restoring = recovery.catch(this.report).finally(() => {
            this.restoring = null
          })
      }
      if (this.lease) {
        this.controller.tick()
        for (const id of this.retryProofs) this.pendingProofs.add(id)
        this.retryProofs.clear()
        this.resumeProofs()
      }
    }, interval)
    this.timer.unref()
  }

  private changed(view: ClusterRecords, id?: string): void {
    if (this.stopped) return
    const replaced = this.records !== view
    this.records = view
    this.controller.changed(view, id)
    if (id === undefined) {
      this.checkOwnership()
      this.resumeProofs()
      this.updatePeers(view)
      for (const [group, attached] of this.groups) this.refresh(group, attached, true)
      if (replaced) this.idleChanged?.()
      this.poolChanged?.()
    } else {
      const attached = this.groups.get(id)
      if (attached) this.refresh(id, attached, false)
      else this.idleChanged?.(id)
    }
    this.controller.tick()
  }

  private retryRegistration(): Promise<void> | undefined {
    if (this.lease) {
      if (this.needsMembershipRead) return this.readMembership(this.lease)
      return this.registration === this.storedRegistration ? undefined : this.storeFeatureLevel()
    }
    if (!this.records?.sessions.has(this.registration.nodeId)) return this.register()
  }

  private async readMembership(lease: string): Promise<void> {
    const listed = await this.store.list('nodes/')
    const view = this.records
    if (this.stopped || this.lease !== lease || !view || view.storeId !== listed.storeId) return
    view.refreshSessions(listed)
    this.needsMembershipRead = false
    this.changed(view)
  }

  private async register(): Promise<void> {
    const registration = this.registration
    const session = await this.coordinator.registerNodeSession(registration)
    if (this.stopped) {
      await this.coordinator.releaseLease(session.lease.id)
      return
    }
    const id = session.lease.id
    this.disposeContact = this.coordinator.observeLease(
      id,
      () => {
        if (this.liveLease !== id) return
        for (const { engine } of this.groups.values()) noteCoordinatorContact(engine)
      },
      () => {
        this.lose(id)
      },
    )
    this.lease = id
    for (const [group, { engine }] of this.groups) {
      engine.nodeSessionLeaseId = id
      this.pendingProofs.add(group)
    }
    this.storedRegistration = registration
    this.needsMembershipRead = this.records !== null
    await this.storeFeatureLevel()
    if (this.needsMembershipRead) await this.readMembership(id)
  }

  private resumeProofs(): void {
    const lease = this.liveLease
    if (!lease || this.stopped) return
    for (const id of this.pendingProofs) {
      if (this.proving.size >= GROUPS_PER_AUTHORITY_READ) break
      if (this.proving.has(id)) continue
      this.pendingProofs.delete(id)
      const group = this.groups.get(id)
      if (!group) continue
      const current = () => !this.stopped && this.liveLease === lease && this.groups.get(id) === group
      const awaitSessionView = () => {
        if (!this.stopped && this.lease === lease && this.groups.get(id) === group) this.pendingProofs.add(id)
      }
      const proof = this.authority
        .read(id)
        .then(async state => {
          if (!current()) return awaitSessionView()
          if (!state || state.inSyncSessionLeases?.[this.registration.nodeId] === lease) return
          const next = await applyCoordinatorRestartRules(group.engine, state)
          if (!current()) return awaitSessionView()
          await beginRestartProof(group.engine, next)
        })
        .catch(error => {
          if (!current()) return awaitSessionView()
          this.retryProofs.add(id)
          this.report(error)
        })
        .finally(() => {
          this.proving.delete(id)
          if (this.pendingProofs.size) this.resumeProofs()
        })
      this.proving.set(id, proof)
    }
  }

  owesRestartProof(engine: ReplicationEngine): boolean {
    const id = engine.config.coordinator?.groupId
    return id !== undefined && (this.pendingProofs.has(id) || this.proving.has(id) || this.retryProofs.has(id))
  }

  private lose(id: string): void {
    if (this.lease !== id) return
    this.lease = null
    this.needsMembershipRead = false
    this.pendingProofs.clear()
    this.retryProofs.clear()
    if (this.records) this.updatePeers(this.records)
    this.controller.tick()
    for (const { engine } of this.groups.values()) {
      engine.nodeSessionLeaseId = null
      engine.coordinatorAuthority = false
      engine.peerTracker.recheckWaiters()
      engine.inSync.restartProof = null
    }
  }

  private checkOwnership(): void {
    const id = this.lease
    if (!id || this.liveLease || this.checkingSession) return
    this.checkingSession = true
    void this.coordinator
      .getLiveNodeSession(this.registration.clusterId, this.registration.nodeId)
      .then(async session => {
        if (this.stopped || this.lease !== id || session?.lease.id === id) return
        this.lose(id)
        await this.disposeContact?.()
        await this.coordinator.releaseLease(id)
      })
      .catch(this.report)
      .finally(() => {
        this.checkingSession = false
      })
  }

  project(state: ReplicationGroupState): ReplicationGroupState {
    if (
      !this.records ||
      this.records.storeId !== state.storeId ||
      (state.observedRevision !== undefined && state.observedRevision >= this.records.revision)
    )
      return state
    const latest = this.records.groups.get(state.groupId)
    if (latest && latest.version >= state.version) return this.records.effective(latest)
    return this.records.effective(state)
  }

  peerLease(engine: ReplicationEngine, peerId: string): string | undefined {
    const lease = this.records?.sessions.get(peerId)?.lease.id
    return lease && engine.config.transport.peers().get(peerId)?.sessionLeaseId === lease ? lease : undefined
  }

  listen(engine: ReplicationEngine, changed: AttachedGroup['changed']): () => void {
    const id = engine.config.coordinator?.groupId
    if (!id) throw new TypeError('An attached database needs a group ID')
    engine.nodeSessionLeaseId = this.lease
    const attached = { engine, changed }
    this.groups.set(id, attached)
    this.recent.delete(id)
    this.clearStopping().catch(this.report)
    this.peakAttached = Math.max(this.peakAttached, this.groups.size)
    this.refresh(id, attached, true)
    return () => {
      this.groups.delete(id)
      this.recent.add(id)
      if (this.recent.size > this.peakAttached) {
        const oldest = this.recent.values().next()
        if (!oldest.done) this.recent.delete(oldest.value)
      }
      this.pendingProofs.delete(id)
      this.retryProofs.delete(id)
    }
  }

  private refresh(id: string, { engine, changed }: AttachedGroup, sessionsChanged: boolean): void {
    const view = this.records
    if (!view) return
    if (sessionsChanged) {
      engine.nodeSessionLeaseId = this.liveLease
      engine.liveNodeIds = [...view.sessions.keys()]
      engine.memberAddresses.markStale()
      for (const [peerId, lease] of engine.memberAddresses.sessionLeaseIds) {
        if (view.sessions.get(peerId)?.lease.id !== lease) engine.peerTracker.forgetConnectionAcks(peerId)
      }
    }
    engine.controllerState = this.controller.status
    const group = view.groups.get(id)
    if (group) changed(view.effective(group))
    else if (engine.coordinatorState && view.revision >= engine.coordinatorState.version)
      applyCoordinatorState(engine, null)
    if (!this.liveLease) engine.coordinatorAuthority = false
    this.poolChanged?.(id)
  }

  async markStopping(unlessServing = false): Promise<void> {
    const lease = this.liveLease
    if (!lease || this.stopped || this.stoppingMarked || (unlessServing && this.groups.size)) return
    this.stoppingMarked = true
    const revision = await this.writeStopping(lease)
    const deadline = performance.now() + this.registration.ttlMs
    while (!this.stopped && (this.records?.revision ?? 0n) < revision && performance.now() < deadline)
      await delay(STOPPING_VIEW_POLL_MS)
  }

  async clearStopping(): Promise<void> {
    if (!this.stoppingMarked || this.stopped) return
    this.stoppingMarked = false
    await this.writeStopping(null)
  }

  private writeStopping(lease: string | null): Promise<bigint> {
    const write = this.stoppingWrite
      .catch(() => undefined)
      .then(() => this.store.setStopping(this.registration.nodeId, lease))
    this.stoppingWrite = write
    return write
  }

  async stop(): Promise<void> {
    this.stopped = true
    this.schedule.stop()
    clearInterval(this.timer)
    await this.restoring
    await Promise.allSettled(this.proving.values())
    await this.disposeWatch?.()
    await this.controller.stop()
    await this.disposeContact?.()
    const lease = this.lease
    this.lease = null
    if (lease) await this.coordinator.releaseLease(lease)
  }
}
