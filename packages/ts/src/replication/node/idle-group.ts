import { stat } from 'node:fs/promises'
import type { Database } from '../../core/database.js'
import {
  deletePeerStates,
  selectAnchoredTerm,
  selectPrimaryTermStart,
  selectSyncMetaRow,
  upsertPrimaryTermStart,
} from '../../core/system-catalog/index.js'
import { selectPageCommit } from '../../core/system-catalog/page-commits-table.js'
import { groupMemberIds, ROW_EXPIRY_FEATURE_LEVEL, SHARED_NODE_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import { replicatesPages } from '../coordinator/page-record.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import type { ReplicationEngine } from '../engine/engine.js'
import type { CopyProof } from '../engine/in-sync-state.js'
import { selectHistoryPosition } from '../engine/shared-history.js'
import { ensurePrimaryTermStart } from '../engine/term-history.js'
import { pageGroups } from '../pages/registry.js'

async function fileIdentity(path: string, losesCachedPages: boolean): Promise<string | undefined> {
  try {
    const file = await stat(path, { bigint: true })
    if (!file.isFile() || !file.size) return
    for (const suffix of ['-wal', '-journal']) {
      const sidecar = await stat(path + suffix).catch((error: NodeJS.ErrnoException) => {
        if (error.code !== 'ENOENT') throw error
      })
      if (sidecar?.size) return
    }
    const identity = [file.dev, file.ino, file.size]
    return (losesCachedPages ? identity : [...identity, file.ctimeNs, file.mtimeNs]).join('/')
  } catch {
    return
  }
}

const opening = new WeakMap<Database, IdleGroup>()

export class IdleGroup {
  private readonly lease: string | null
  private readonly store: string
  private readonly term: bigint
  private readonly primary: boolean
  private readonly path: string
  private readonly isStored: boolean
  private readonly acknowledged: bigint
  private readonly assignedBeforeTerm: bigint
  private readonly proofs: Map<string, CopyProof> | undefined
  private readonly commitId?: string
  private readonly snapshotId?: string
  private identity?: string
  private recorded?: bigint
  private promotion?: ReplicationGroupState

  constructor(engine: ReplicationEngine, state: ReplicationGroupState) {
    this.lease = engine.host?.liveLease ?? null
    this.store = state.storeId
    this.term = state.primaryTerm
    this.primary = state.currentPrimary?.nodeId === engine.nodeId
    this.path = engine.database.path
    this.isStored = engine.database.groupStorage.member !== null
    this.acknowledged = engine.lastLocalSeq
    this.snapshotId = state.pageSnapshotId
    this.commitId = pageGroups.get(engine)?.history.current?.commitId
    this.assignedBeforeTerm = engine.history.assignedBeforeTerm
    if (engine.inSync.copyProofs.size) this.proofs = new Map(engine.inSync.copyProofs)
  }

  /**
   * Returns whether a node can close a group without the loss of a write that another member lacks.
   *
   * @param engine - The engine of the group.
   * @param leavesOutAbsent - Whether a primary can close the group while a member outside the in-sync set is away. The
   * pool allows that for a group that it opens only for an upload, because it finds the group closed in that state.
   */
  static settled(engine: ReplicationEngine, leavesOutAbsent = false): boolean {
    const state = engine.coordinatorState
    const primary = state?.currentPrimary?.nodeId
    if (
      !state ||
      state.pageUpgrade ||
      !primary ||
      !engine.running ||
      engine.syncState.phase !== 'ready' ||
      !engine.host?.liveLease ||
      state.inSyncSessionLeases?.[engine.nodeId] !== engine.host.liveLease ||
      !state.inSyncNodeIds.includes(engine.nodeId) ||
      engine.database.rowExpiryEnabled ||
      engine.backgroundWrites ||
      engine.history.reconciling ||
      engine.history.anchoredTerm !== state.primaryTerm ||
      engine.history.pendingTermStart ||
      engine.inSync.restartProof
    )
      return false
    for (const id of engine.inSync.pendingAdmissions.keys()) {
      const lease = state.inSyncSessionLeases?.[id]
      if (primary !== engine.nodeId || !state.inSyncNodeIds.includes(id)) return false
      if (!lease || lease !== engine.host.peerLease(engine, id)) return false
    }
    const peers = engine.config.transport.peers()
    const members = groupMemberIds(state).filter(
      id => !leavesOutAbsent || state.inSyncNodeIds.includes(id) || peers.has(id),
    )
    if (replicatesPages(state)) {
      const pages = pageGroups.get(engine)
      const point = pages?.history.current
      if (!pages || pages.replaced || !point || point.sequence !== engine.lastLocalSeq) return false
      if (primary !== engine.nodeId) return !peers.has(primary)
      return (
        engine.coordinatorAuthority &&
        members.every(id => state.inSyncNodeIds.includes(id) && pages.history.holds(id, point.order))
      )
    }
    if (primary !== engine.nodeId) return !peers.has(primary)
    return (
      engine.coordinatorAuthority &&
      members.every(
        id =>
          id === primary ||
          (state.inSyncNodeIds.includes(id) &&
            (engine.peerTracker.connectionAckedSeq(id) ?? -1n) >= engine.lastLocalSeq),
      )
    )
  }

  static awaitsPrimary(engine: ReplicationEngine): boolean {
    const state = engine.coordinatorState
    const primary = state?.currentPrimary?.nodeId
    const lease = engine.host?.liveLease
    const pages = pageGroups.get(engine)
    const point = pages?.history.current
    return (
      !!state &&
      replicatesPages(state) &&
      !state.pageUpgrade &&
      !!primary &&
      primary !== engine.nodeId &&
      !engine.config.transport.peers().has(primary) &&
      engine.running &&
      engine.syncState.phase === 'pending' &&
      !!lease &&
      state.inSyncSessionLeases?.[engine.nodeId] === lease &&
      state.inSyncNodeIds.includes(engine.nodeId) &&
      !state.repairingNodeIds.includes(engine.nodeId) &&
      !state.faultedNodeIds.includes(engine.nodeId) &&
      !engine.database.rowExpiryEnabled &&
      !engine.backgroundWrites &&
      !engine.history.reconciling &&
      !engine.inSync.restartProof &&
      !engine.host?.owesRestartProof(engine) &&
      !!pages?.activated &&
      !pages.replaced &&
      point?.sequence === engine.lastLocalSeq
    )
  }

  async remember(): Promise<boolean> {
    this.identity = await fileIdentity(this.path, this.isStored)
    return this.identity !== undefined
  }

  async unchanged(path: string): Promise<boolean> {
    if (path !== this.path || this.identity === undefined) return false
    return this.identity === (await fileIdentity(path, this.isStored))
  }

  observe(state: ReplicationGroupState | undefined, node: string, lease: string | null): boolean {
    if (
      state &&
      this.lease &&
      this.store === state.storeId &&
      state.retiredToClusterId === undefined &&
      state.featureLevel >= SHARED_NODE_FEATURE_LEVEL &&
      state.featureLevel <= ROW_EXPIRY_FEATURE_LEVEL &&
      state.primaryTerm > (this.recorded ?? this.term) &&
      state.currentPrimary?.nodeId === node &&
      state.votingDataBearingNodeIds.includes(node) &&
      state.inSyncNodeIds.includes(node) &&
      state.inSyncSessionLeases?.[node] === this.lease &&
      !state.repairingNodeIds.includes(node) &&
      !state.faultedNodeIds.includes(node) &&
      (this.lease === lease || this.promotion?.version === state.version)
    ) {
      this.promotion = state
      return true
    }
    this.promotion = undefined
    return false
  }

  async recordPromotion(database: Database, current: () => ReplicationGroupState | undefined): Promise<void> {
    const state = this.promotion
    if (!state || current() !== state) return
    const term = await database.admitReplicationWrite(lease =>
      lease(conn =>
        conn.transaction(async tx => {
          if ((await selectSyncMetaRow(tx))?.status !== 'ready' || (await selectAnchoredTerm(tx)) !== this.term) return
          const previous = await selectPrimaryTermStart(tx)
          if (previous && previous.term >= state.primaryTerm) return
          const seq = await selectHistoryPosition(tx, state.votingDataBearingNodeIds)
          if (current() !== state) return
          await deletePeerStates(tx)
          await upsertPrimaryTermStart(tx, { term: state.primaryTerm, seq })
          return state.primaryTerm
        }),
      ),
    )
    if (term !== undefined) {
      this.recorded = term
      if (this.promotion === state) this.promotion = undefined
    }
  }

  resume(database: Database): void {
    opening.set(database, this)
  }

  static async continueSession(engine: ReplicationEngine, state: ReplicationGroupState): Promise<boolean> {
    const idle = opening.get(engine.database)
    opening.delete(engine.database)
    if (
      !idle ||
      !idle.lease ||
      idle.store !== state.storeId ||
      idle.term > state.primaryTerm ||
      !state.inSyncNodeIds.includes(engine.nodeId) ||
      state.inSyncSessionLeases?.[engine.nodeId] !== idle.lease ||
      state.repairingNodeIds.includes(engine.nodeId) ||
      state.faultedNodeIds.includes(engine.nodeId) ||
      (state.pageSnapshotId ?? idle.snapshotId) !== idle.snapshotId ||
      engine.host?.liveLease !== idle.lease
    )
      return false
    const primary = state.currentPrimary?.nodeId === engine.nodeId
    if (state.primaryTerm === idle.term && primary !== idle.primary) return false
    if (replicatesPages(state)) {
      if (!idle.commitId || idle.acknowledged !== engine.lastLocalSeq) return false
      const point = await selectPageCommit(engine.writerConn)
      if (
        point?.commitId !== idle.commitId ||
        point.sequence !== idle.acknowledged ||
        engine.host?.liveLease !== idle.lease
      )
        return false
      if (primary && state.primaryTerm === idle.term && idle.proofs)
        for (const [id, proof] of idle.proofs) engine.inSync.copyProofs.set(id, proof)
      return true
    }
    if (
      !(await engine.log.isSyncCompleted()) ||
      (await selectAnchoredTerm(engine.writerConn)) !== idle.term ||
      engine.host?.liveLease !== idle.lease
    )
      return false
    if (!primary) return true
    if (idle.term === state.primaryTerm) {
      const assigned = idle.assignedBeforeTerm > idle.acknowledged ? idle.assignedBeforeTerm : idle.acknowledged
      if (engine.lastLocalSeq !== assigned) return false
      engine.history.assignedBeforeTerm = idle.assignedBeforeTerm
    } else if (idle.recorded === state.primaryTerm) {
      engine.history.assignedBeforeTerm = engine.lastLocalSeq
    }
    await ensurePrimaryTermStart(engine)
    if (idle.term === state.primaryTerm && engine.history.termStartTerm === idle.term) {
      engine.inSync.acknowledgedSeq = idle.acknowledged
      if (idle.proofs) for (const [id, proof] of idle.proofs) engine.inSync.copyProofs.set(id, proof)
    }
    return true
  }
}
