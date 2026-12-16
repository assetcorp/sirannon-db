import type { ClusterRecords } from '../coordinator/cluster-records.js'
import { compatibilityAllowsPromotion } from '../coordinator/compatibility.js'
import type { EtcdClusterCoordinator } from '../coordinator/etcd.js'
import type { EtcdClusterStore } from '../coordinator/etcd-cluster-store.js'
import {
  isEligiblePromotionSession,
  MIN_AUTOMATIC_FAILOVER_VOTERS,
  SHARED_NODE_FEATURE_LEVEL,
} from '../coordinator/group-rules.js'
import type { CoordinatorWatchDisposer, ReplicationGroupState } from '../coordinator/types.js'
import type { CoordinatorControllerConfig } from '../types.js'

const PROMOTION_CONCURRENCY = 64
const GROUPS_PER_PROMOTION = 8
const GROUPS_PER_TURN = 512
const FULL_PASS_INTERVAL_MS = 60_000

export class ClusterController {
  private lease: string | null = null
  private observing: CoordinatorWatchDisposer | undefined
  private bid: Promise<void> | null = null
  private refreshingSession: Promise<void> | null = null
  private view: ClusterRecords | null = null
  private readonly queued = new Set<string>()
  private scan: IterableIterator<string> | undefined
  private scanAgain = false
  private backgroundPromotion: { started: number } | undefined
  private continuation: ReturnType<typeof setImmediate> | undefined
  private readonly working = new Set<string>()
  private readonly seen = new Set<string>()
  private heldSince = 0
  private lastPass = 0
  private awaitingWatch = false
  private listing: Promise<void> | null = null
  private stopped = false
  private graceTimer: ReturnType<typeof setTimeout> | null = null
  readonly enabled: boolean

  constructor(
    private readonly store: EtcdClusterStore,
    private readonly coordinator: EtcdClusterCoordinator,
    private readonly holderId: string,
    private readonly nodeId: string,
    private readonly sessionLease: () => string | null,
    private readonly sessionTtlMs: number,
    private readonly config: CoordinatorControllerConfig,
    private readonly report: (error: unknown) => void,
    private readonly activeGroups: () => Iterable<string>,
  ) {
    this.enabled = config.enabled !== false
  }

  get status(): 'active' | 'standby' | 'disabled' {
    return !this.enabled ? 'disabled' : this.lease ? 'active' : 'standby'
  }

  changed(records: ClusterRecords, groupId?: string): void {
    this.view = records
    for (const id of records.sessions.keys()) this.seen.add(id)
    if (!this.lease || this.stopped) return
    if (records.controller?.id !== this.lease) return
    this.awaitingWatch = false
    if (groupId !== undefined) this.queued.add(groupId)
    else {
      for (const id of this.activeGroups()) this.queued.add(id)
      for (const id of this.working) this.queued.add(id)
      if (this.scan) this.scanAgain = true
      else this.scan = records.groups.keys()
    }
    this.pump()
  }

  tick(): void {
    if (this.stopped || !this.enabled || !this.view) return
    if (!this.sessionLease()) {
      if (this.lease) void this.release().catch(this.report)
      return
    }
    if (this.lease) {
      const now = performance.now()
      const interval = this.config.tickIntervalMs ?? 1000
      if (this.backgroundPromotion && now - this.backgroundPromotion.started >= interval) {
        this.backgroundPromotion = undefined
        this.pump()
      }
      const elapsed = now - this.lastPass
      if (elapsed >= FULL_PASS_INTERVAL_MS || (this.awaitingWatch && elapsed >= interval)) this.fullPass()
    } else if (!this.view.controller && !this.bid) {
      this.bid = this.acquire()
        .catch(this.report)
        .finally(() => {
          this.bid = null
        })
    }
  }

  private async acquire(): Promise<void> {
    const acquired = await this.coordinator.tryAcquireControllerLease({
      clusterId: this.store.clusterId,
      holderId: this.holderId,
      metadata: { nodeId: this.nodeId },
      ttlMs: this.config.leaseTtlMs ?? 10_000,
    })
    if (!acquired.acquired) return
    if (this.stopped || !this.sessionLease()) {
      await this.coordinator.releaseLease(acquired.lease.id)
      return
    }
    this.observing = this.coordinator.observeLease(
      acquired.lease.id,
      () => this.refreshSession(acquired.lease.id),
      () => {
        if (this.lease !== acquired.lease.id) return
        this.clearLease()
      },
    )
    this.lease = acquired.lease.id
    this.refreshSession(acquired.lease.id)
    this.heldSince = performance.now()
    this.scheduleGraceCheck()
    this.lastPass = this.heldSince
    this.awaitingWatch = true
    if (this.view?.controller?.id === this.lease) this.changed(this.view)
  }

  private refreshSession(controller: string): void {
    if (this.stopped || this.lease !== controller || this.refreshingSession) return
    const session = this.sessionLease()
    if (!session) return
    this.refreshingSession = this.store
      .refreshControllerSession(this.nodeId, session, controller)
      .catch(error => {
        if (this.lease === controller && this.sessionLease() === session) this.report(error)
      })
      .finally(() => {
        this.refreshingSession = null
      })
  }

  private scheduleGraceCheck(): void {
    const remaining = this.sessionTtlMs - (performance.now() - this.heldSince)
    if (remaining > 0) {
      this.graceTimer = setTimeout(() => this.scheduleGraceCheck(), Math.ceil(remaining))
      this.graceTimer.unref()
      return
    }
    if (this.view && this.view.controller?.id === this.lease) this.changed(this.view)
    else this.fullPass()
  }

  private fullPass(): void {
    if (this.listing || !this.lease || this.stopped) return
    this.awaitingWatch = false
    this.lastPass = performance.now()
    this.listing = this.store
      .list('', this.view)
      .then(records => {
        if (this.stopped || records.controller?.id !== this.lease) return
        const latest = this.view
        this.changed(
          latest && latest.storeId === records.storeId && latest.revision > records.revision ? latest : records,
        )
      })
      .catch(this.report)
      .finally(() => {
        this.listing = null
      })
  }

  private pump(): void {
    if (this.continuation) return
    const session = this.sessionLease()
    if (this.stopped || !session || !this.lease || this.view?.controller?.id !== this.lease) return
    const records = this.view
    const lease = this.lease
    let batch: { group: ReplicationGroupState; target: string }[] = []
    let background = false
    const submit = () => {
      const groups = batch
      const throttle =
        background &&
        groups.some(({ group }) => group.currentPrimary && !records.sessions.has(group.currentPrimary.nodeId))
      const promotion = throttle ? { started: performance.now() } : undefined
      if (promotion) this.backgroundPromotion = promotion
      batch = []
      void this.store
        .promote(records, groups, lease, this.nodeId, session)
        .catch(this.report)
        .finally(() => {
          if (this.lease !== lease) return
          if (this.backgroundPromotion === promotion) this.backgroundPromotion = undefined
          for (const { group } of groups) this.working.delete(group.groupId)
          this.pump()
        })
    }
    const consider = (id: string) => {
      const group = records.groups.get(id)
      if (
        !group ||
        group.retiredToClusterId !== undefined ||
        group.featureLevel < SHARED_NODE_FEATURE_LEVEL ||
        group.votingDataBearingNodeIds.length < MIN_AUTOMATIC_FAILOVER_VOTERS
      )
        return
      const target = this.target(records, group)
      if (!target) return
      this.working.add(id)
      batch.push({ group, target })
      if (batch.length === GROUPS_PER_PROMOTION) submit()
    }
    let remaining = GROUPS_PER_TURN
    let deferred = false
    for (const id of this.queued) {
      if (this.working.size >= PROMOTION_CONCURRENCY) break
      if (this.working.has(id)) continue
      const reserveForScan =
        this.scan &&
        !this.backgroundPromotion &&
        (remaining <= GROUPS_PER_TURN / 2 || this.working.size === PROMOTION_CONCURRENCY - 1)
      if (!remaining || reserveForScan) {
        deferred = true
        break
      }
      remaining--
      this.queued.delete(id)
      consider(id)
    }
    if (batch.length) submit()
    background = true
    while (this.scan && !this.backgroundPromotion && remaining && this.working.size < PROMOTION_CONCURRENCY) {
      const next = this.scan.next()
      if (next.done) {
        this.scan = this.scanAgain ? records.groups.keys() : undefined
        this.scanAgain = false
        continue
      }
      remaining--
      if (!this.working.has(next.value)) consider(next.value)
    }
    if (batch.length) submit()
    if ((deferred || (this.scan && !this.backgroundPromotion)) && this.working.size < PROMOTION_CONCURRENCY) {
      this.continuation = setImmediate(() => {
        this.continuation = undefined
        this.pump()
      })
    }
  }

  private target(records: ClusterRecords, group: ReplicationGroupState): string | undefined {
    const primary = group.currentPrimary?.nodeId
    const session = primary ? records.sessions.get(primary) : undefined
    if (primary && !session && !this.seen.has(primary) && performance.now() - this.heldSince < this.sessionTtlMs) return
    const eligible = (id: string) =>
      !records.drains.has(id) &&
      !records.stopping.has(id) &&
      isEligiblePromotionSession(group, id, records.sessions.get(id) ?? null)
    const voters = group.votingDataBearingNodeIds
    let hash = 0
    for (const ch of group.groupId) hash = (Math.imul(hash, 31) + ch.charCodeAt(0)) >>> 0
    const preferred = voters[hash % voters.length]
    if (
      primary &&
      session &&
      !records.drains.has(primary) &&
      !records.stopping.has(primary) &&
      !group.drainingNodeIds.includes(primary) &&
      !group.repairingNodeIds.includes(primary) &&
      !group.faultedNodeIds.includes(primary) &&
      compatibilityAllowsPromotion(group.compatibility, session.compatibility)
    ) {
      return preferred !== primary && voters.every(eligible) ? preferred : undefined
    }
    return eligible(preferred) ? preferred : voters.find(eligible)
  }

  async stop(): Promise<void> {
    this.stopped = true
    await this.bid
    await this.release()
    await this.refreshingSession
    await this.listing
  }
  private clearLease(): void {
    this.lease = null
    this.backgroundPromotion = undefined
    this.working.clear()
    this.queued.clear()
    this.scan = undefined
    this.scanAgain = false
    if (this.continuation) clearImmediate(this.continuation)
    this.continuation = undefined
    if (this.graceTimer) clearTimeout(this.graceTimer)
    this.graceTimer = null
  }
  private async release(): Promise<void> {
    const lease = this.lease
    this.clearLease()
    await this.observing?.()
    if (lease) await this.coordinator.releaseLease(lease)
  }
}
