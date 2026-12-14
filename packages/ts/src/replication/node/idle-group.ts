import { stat } from 'node:fs/promises'
import type { Database } from '../../core/database.js'
import { selectAnchoredTerm } from '../../core/system-catalog/index.js'
import { groupMemberIds } from '../coordinator/group-rules.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import type { ReplicationEngine } from '../engine/engine.js'
import type { CopyProof } from '../engine/in-sync-state.js'
import { ensurePrimaryTermStart } from '../engine/term-history.js'

async function fileIdentity(path: string): Promise<string | undefined> {
  try {
    const file = await stat(path, { bigint: true })
    if (!file.isFile() || !file.size) return
    for (const suffix of ['-wal', '-journal']) {
      const sidecar = await stat(path + suffix).catch((error: NodeJS.ErrnoException) => {
        if (error.code !== 'ENOENT') throw error
      })
      if (sidecar?.size) return
    }
    return [file.dev, file.ino, file.size, file.ctimeNs, file.mtimeNs].join('/')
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
  private readonly acknowledged: bigint
  private readonly assignedBeforeTerm: bigint
  private readonly proofs: Map<string, CopyProof> | undefined
  private identity?: string

  constructor(engine: ReplicationEngine, state: ReplicationGroupState) {
    this.lease = engine.host?.liveLease ?? null
    this.store = state.storeId
    this.term = state.primaryTerm
    this.primary = state.currentPrimary?.nodeId === engine.nodeId
    this.path = engine.database.path
    this.acknowledged = engine.lastLocalSeq
    this.assignedBeforeTerm = engine.history.assignedBeforeTerm
    if (engine.inSync.copyProofs.size) this.proofs = new Map(engine.inSync.copyProofs)
  }

  static settled(engine: ReplicationEngine): boolean {
    const state = engine.coordinatorState
    const primary = state?.currentPrimary?.nodeId
    if (
      !state ||
      !primary ||
      !engine.running ||
      engine.syncState.phase !== 'ready' ||
      !engine.host?.liveLease ||
      !state.inSyncNodeIds.includes(engine.nodeId) ||
      engine.database.rowExpiryEnabled ||
      engine.backgroundWrites ||
      engine.history.reconciling ||
      engine.history.anchoredTerm !== state.primaryTerm ||
      engine.history.pendingTermStart ||
      engine.inSync.restartProof ||
      engine.inSync.pendingAdmissions.size
    )
      return false
    if (primary !== engine.nodeId) return !engine.config.transport.peers().has(primary)
    return (
      engine.coordinatorAuthority &&
      groupMemberIds(state).every(
        id =>
          id === primary ||
          (state.inSyncNodeIds.includes(id) &&
            (engine.peerTracker.connectionAckedSeq(id) ?? -1n) >= engine.lastLocalSeq),
      )
    )
  }

  async remember(): Promise<boolean> {
    this.identity = await fileIdentity(this.path)
    return this.identity !== undefined
  }

  async unchanged(path: string): Promise<boolean> {
    return path === this.path && this.identity !== undefined && this.identity === (await fileIdentity(path))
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
      !(await engine.log.isSyncCompleted()) ||
      (await selectAnchoredTerm(engine.writerConn)) !== idle.term ||
      engine.host?.liveLease !== idle.lease
    )
      return false
    const primary = state.currentPrimary?.nodeId === engine.nodeId
    if (state.primaryTerm === idle.term && primary !== idle.primary) return false
    if (!primary) return true
    if (idle.term === state.primaryTerm) {
      const assigned = idle.assignedBeforeTerm > idle.acknowledged ? idle.assignedBeforeTerm : idle.acknowledged
      if (engine.lastLocalSeq !== assigned) return false
      engine.history.assignedBeforeTerm = idle.assignedBeforeTerm
    }
    await ensurePrimaryTermStart(engine)
    if (idle.term === state.primaryTerm && engine.history.termStartTerm === idle.term) {
      engine.inSync.acknowledgedSeq = idle.acknowledged
      if (idle.proofs) for (const [id, proof] of idle.proofs) engine.inSync.copyProofs.set(id, proof)
    }
    return true
  }
}
