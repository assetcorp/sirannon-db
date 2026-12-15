import { AsyncResource } from 'node:async_hooks'
import { isGroupMember } from '../coordinator/group-rules.js'
import type { PeerState } from '../peer-types.js'
import type { ReplicationBatch } from '../types.js'
import { refusePlaintextPeer, withholdsDataFrom } from './encryption-refusal.js'
import type { ReplicationEngine } from './engine.js'
import { ensurePrimaryTermStart, historyOrigins } from './term-history.js'

/**
 * Sends committed changes to peers and checks for missed changes on a timer. Each pass fills the slots that
 * a peer's window of `maxPendingBatches` unacknowledged batches has open when the tick starts, so that a peer that
 * falls behind catches up while new writes arrive, and a send that fails frees no slot within the same tick. In
 * coordinator mode, the loop sends only while this node holds primary authority and has recorded the start of its term, only to the group's
 * members, and it sends every change of the group's history that the log holds, including the changes that this node
 * applied from earlier primaries; otherwise, the topology's `shouldReplicateTo` picks the peers.
 *
 * @internal
 */
export class SenderLoop {
  private pruneDirty = true
  private pending = false
  private sending: Promise<void> | null = null
  private timer: ReturnType<typeof setInterval> | null = null
  private dispatch: (() => void) | null = null
  private readonly awaitingPosition = new Map<string, number>()

  constructor(private readonly engine: ReplicationEngine) {}

  start(): void {
    if (this.dispatch) return
    this.dispatch = AsyncResource.bind(() => {
      if (this.sending !== null) return
      this.sending = Promise.resolve()
        .then(() => this.flush())
        .finally(() => {
          this.sending = null
          if (this.pending) this.dispatch?.()
        })
    })
    this.arm()
  }

  arm(): void {
    if (this.timer !== null || !this.dispatch) return
    this.timer = setInterval(() => {
      if (!this.engine.host) this.pruneDirty = true
      this.checkProgress()
    }, this.engine.batchIntervalMs)
    this.timer.unref?.()
  }

  connected(peerId: string): void {
    const engine = this.engine
    this.awaitingPosition.delete(peerId)
    if (
      engine.coordinatorAuthority &&
      engine.inSync.acknowledgedSeq > 0n &&
      engine.coordinatorState?.inSyncNodeIds.includes(peerId)
    )
      this.awaitingPosition.set(peerId, Date.now() + Math.min(engine.ackTimeoutMs, engine.batchIntervalMs))
    this.arm()
  }

  checkProgress(): void {
    const engine = this.engine
    if (!engine.host || this.pruneDirty) {
      this.wake()
      return
    }
    if (engine.coordinatorAuthority) {
      for (const id of engine.config.transport.peers().keys()) {
        const peer = engine.peerTracker.getPeerState(id)
        if (!peer || peer.pendingBatches || peer.lastSentSeq < engine.lastLocalSeq) {
          this.wake()
          return
        }
      }
    }
    if (this.timer !== null) clearInterval(this.timer)
    this.timer = null
  }

  wake(): void {
    if (!this.dispatch || !this.engine.running) return
    this.arm()
    this.pending = true
    this.dispatch()
  }

  noteAck(peerId: string, previousPending: number): void {
    this.pruneDirty = true
    this.arm()
    const peer = this.engine.peerTracker.getPeerState(peerId)
    if (
      (this.awaitingPosition.delete(peerId) || previousPending > (peer?.pendingBatches ?? 0)) &&
      peer?.connected &&
      peer.lastSentSeq < this.engine.lastLocalSeq &&
      peer.pendingBatches < this.engine.maxPendingBatches
    )
      this.wake()
  }

  private async flush(): Promise<void> {
    this.pending = false
    const engine = this.engine
    if (!engine.running || !this.dispatch) return
    try {
      engine.lastSentSeq = engine.host ? engine.lastLocalSeq : await engine.log.getLocalSeq()
      if (!engine.host || engine.coordinatorAuthority) await this.sendPendingBatches()
      if (this.pruneDirty) {
        this.pruneDirty = false
        await this.updatePruneBoundary()
      }
    } catch (error) {
      this.pruneDirty = true
      engine.emitError({
        error: error instanceof Error ? error : new Error(String(error)),
        operation: 'sender-loop',
        recoverable: true,
      })
    }
  }

  async stop(): Promise<void> {
    if (this.timer !== null) clearInterval(this.timer)
    this.timer = null
    this.dispatch = null
    this.pending = false
    await this.sending
  }

  private async updatePruneBoundary(): Promise<void> {
    const engine = this.engine
    const minAcked = await engine.log.getMinAckedSeq()
    engine.database.holdChangeLogPruning('replication', minAcked)
    if (!engine.tracker) return
    if (minAcked === null) {
      engine.tracker.clearPruneBoundary('replication')
    } else {
      engine.tracker.setPruneBoundary('replication', minAcked)
    }
  }

  private async sendPendingBatches(): Promise<void> {
    const engine = this.engine
    const peers = engine.config.transport.peers()
    const nowMs = Date.now()
    if (engine.coordinatorAuthority) await ensurePrimaryTermStart(engine)
    const state = engine.coordinatorState
    const origins = engine.isCoordinatorMode() ? historyOrigins(engine) : undefined
    let latest: ReplicationBatch | undefined
    const read = async (afterSeq: bigint) => {
      if (latest?.afterSeq === afterSeq && latest.toSeq === engine.lastLocalSeq && state === engine.coordinatorState)
        return latest
      const batch = await engine.log.readBatch(
        afterSeq,
        engine.batchSize,
        origins,
        (engine.coordinatorState?.featureLevel ?? 0) >= 4,
      )
      if (engine.host && batch?.toSeq === engine.lastLocalSeq && state === engine.coordinatorState)
        latest = { ...batch, afterSeq }
      return batch
    }

    for (const [peerId, peerInfo] of peers) {
      if (!this.shouldReplicateTo(peerId, peerInfo.role)) {
        continue
      }
      if (withholdsDataFrom(engine, peerInfo)) {
        refusePlaintextPeer(engine, peerId)
        continue
      }

      const peerState = engine.peerTracker.getPeerState(peerId)
      const deadline = this.awaitingPosition.get(peerId)
      if (deadline !== undefined && nowMs < deadline) continue
      this.awaitingPosition.delete(peerId)
      if (!peerState) {
        await this.sendNextBatch(peerId, undefined, read, nowMs)
        continue
      }
      engine.peerTracker.expireTimedOutBatches(peerId, nowMs, engine.ackTimeoutMs)
      const openSlots = engine.maxPendingBatches - peerState.pendingBatches
      for (let sent = 0; sent < openSlots; sent++) {
        if (engine.host && peerState.inFlightBatches.some(batch => batch.sentAt === Number.POSITIVE_INFINITY)) break
        if (!(await this.sendNextBatch(peerId, peerState, read, nowMs))) break
      }
    }
  }

  private async sendNextBatch(
    peerId: string,
    peerState: PeerState | undefined,
    read: (afterSeq: bigint) => Promise<ReplicationBatch | null>,
    nowMs: number,
  ): Promise<boolean> {
    const engine = this.engine
    const fromSeq = peerState?.lastSentSeq ?? engine.lastSentSeq
    if (engine.host && fromSeq >= engine.lastLocalSeq) return false
    const term = engine.coordinatorState?.primaryTerm
    const connection = engine.config.transport.peers().get(peerId)
    const rawBatch = await read(fromSeq)
    const peer = engine.config.transport.peers().get(peerId)
    if (
      !rawBatch ||
      !this.dispatch ||
      !engine.running ||
      !peer ||
      (engine.host && peer !== connection) ||
      withholdsDataFrom(engine, peer) ||
      term !== engine.coordinatorState?.primaryTerm ||
      (peerState && fromSeq !== peerState.lastSentSeq) ||
      !this.shouldReplicateTo(peerId, peer.role)
    )
      return false
    const batch = engine.decorate({ ...rawBatch, afterSeq: fromSeq })

    const previousSeq = peerState?.lastSentSeq ?? 0n
    const inFlight = {
      batchId: batch.batchId,
      fromSeq: batch.fromSeq,
      toSeq: batch.toSeq,
      sentAt: engine.host ? Number.POSITIVE_INFINITY : nowMs,
    }
    if (peerState) {
      peerState.pendingBatches += 1
      peerState.lastSentSeq = batch.toSeq
      engine.peerTracker.recordInFlightBatch(peerId, inFlight)
    }

    engine.config.transport
      .send(peerId, batch)
      .then(() => {
        if (!engine.host) return
        inFlight.sentAt = Date.now()
        if (
          peerState?.connected &&
          peerState.lastSentSeq < engine.lastLocalSeq &&
          peerState.pendingBatches < engine.maxPendingBatches
        )
          this.wake()
      })
      .catch((err: unknown) => {
        const wrappedErr = err instanceof Error ? err : new Error(String(err))
        engine.emitError({ error: wrappedErr, operation: 'transport-send', peerId, recoverable: true })
        if (peerState) {
          const idx = peerState.inFlightBatches.indexOf(inFlight)
          if (idx < 0) return
          peerState.inFlightBatches.splice(idx, 1)
          if (peerState.pendingBatches > 0) {
            peerState.pendingBatches -= 1
          }
          if (previousSeq < peerState.lastSentSeq) {
            peerState.lastSentSeq = previousSeq
          }
        }
      })

    if (engine.config.flowControl?.maxLagSeconds && peerState) {
      const lagMs = Number(batch.toSeq - peerState.lastAckedSeq) * engine.batchIntervalMs
      const maxLagMs = engine.config.flowControl.maxLagSeconds * 1000
      if (lagMs > maxLagMs && engine.config.flowControl.onLagExceeded) {
        engine.config.flowControl.onLagExceeded(peerId, lagMs)
      }
    }
    return true
  }

  private shouldReplicateTo(peerId: string, peerRole: 'primary' | 'replica'): boolean {
    const engine = this.engine
    if (!engine.isCoordinatorMode()) {
      return engine.config.topology.shouldReplicateTo(peerId, peerRole)
    }
    const state = engine.coordinatorState
    if (!state || !engine.coordinatorAuthority || peerId === engine.nodeId) return false
    return engine.history.termStartTerm === state.primaryTerm && isGroupMember(state, peerId)
  }
}
