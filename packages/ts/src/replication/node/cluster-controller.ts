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
const FULL_PASS_INTERVAL_MS = 60_000

export class ClusterController {
  private lease: string | null = null
  private observing: CoordinatorWatchDisposer | undefined
  private bid: Promise<void> | null = null
  private view: ClusterRecords | null = null
  private readonly queued = new Set<string>()
  private readonly working = new Set<string>()
  private readonly seen = new Set<string>()
  private heldSince = 0
  private lastPass = 0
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
    if (!this.lease || this.stopped) return
    if (records.controller?.id !== this.lease) return
    for (const id of records.sessions.keys()) this.seen.add(id)
    if (groupId !== undefined) this.queued.add(groupId)
    else {
      for (const id of this.activeGroups()) this.queued.add(id)
      for (const id of records.groups.keys()) this.queued.add(id)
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
      if (performance.now() - this.lastPass >= FULL_PASS_INTERVAL_MS) this.fullPass()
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
    this.lease = acquired.lease.id
    this.seen.clear()
    this.heldSince = performance.now()
    this.observing = this.coordinator.observeLease(
      this.lease,
      () => {},
      () => {
        if (this.lease !== acquired.lease.id) return
        this.lease = null
        this.queued.clear()
      },
    )
    this.graceTimer = setTimeout(() => this.fullPass(), this.sessionTtlMs)
    this.graceTimer.unref()
    this.fullPass()
  }

  private fullPass(): void {
    if (this.listing || !this.lease || this.stopped) return
    this.lastPass = performance.now()
    this.listing = this.store
      .list()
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
    const session = this.sessionLease()
    if (this.stopped || !session || !this.lease || this.view?.controller?.id !== this.lease) return
    const records = this.view
    const lease = this.lease
    let batch: { group: ReplicationGroupState; target: string }[] = []
    const submit = () => {
      const groups = batch
      batch = []
      void this.store
        .promote(records, groups, lease, this.nodeId, session)
        .catch(this.report)
        .finally(() => {
          for (const { group } of groups) this.working.delete(group.groupId)
          this.pump()
        })
    }
    for (const id of this.queued) {
      if (this.working.size >= PROMOTION_CONCURRENCY) break
      if (this.working.has(id)) continue
      this.queued.delete(id)
      const group = records.groups.get(id)
      if (
        !group ||
        group.retiredToClusterId !== undefined ||
        group.featureLevel < SHARED_NODE_FEATURE_LEVEL ||
        group.votingDataBearingNodeIds.length < MIN_AUTOMATIC_FAILOVER_VOTERS
      )
        continue
      const target = this.target(records, group)
      if (!target) continue
      this.working.add(id)
      batch.push({ group, target })
      if (batch.length === GROUPS_PER_PROMOTION) submit()
    }
    if (batch.length) submit()
  }

  private target(records: ClusterRecords, group: ReplicationGroupState): string | undefined {
    const primary = group.currentPrimary?.nodeId
    const session = primary ? records.sessions.get(primary) : undefined
    if (primary && !session && !this.seen.has(primary) && performance.now() - this.heldSince < this.sessionTtlMs) return
    const eligible = (id: string) =>
      !records.drains.has(id) && isEligiblePromotionSession(group, id, records.sessions.get(id) ?? null)
    const voters = group.votingDataBearingNodeIds
    let hash = 0
    for (const ch of group.groupId) hash = (Math.imul(hash, 31) + ch.charCodeAt(0)) >>> 0
    const preferred = voters[hash % voters.length]
    if (
      primary &&
      session &&
      !records.drains.has(primary) &&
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
    this.queued.clear()
    if (this.graceTimer) clearTimeout(this.graceTimer)
    await this.bid
    await this.release()
    await this.listing
  }
  private async release(): Promise<void> {
    const lease = this.lease
    this.lease = null
    this.queued.clear()
    await this.observing?.()
    if (lease) await this.coordinator.releaseLease(lease)
  }
}
