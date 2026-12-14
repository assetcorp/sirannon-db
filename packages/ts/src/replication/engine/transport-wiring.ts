import { HLC, HlcOverflowError } from '../../core/sync/hlc.js'
import { setForeignKeysEnabled } from '../../core/system-catalog/index.js'
import { BatchValidationError, ReplicationError } from '../errors.js'
import type { NodeInfo, ReplicationBatch } from '../types.js'
import { assertInboundCoordinatorMessage, assertNoRestartProofPending } from './coordinator-authority.js'
import { handleCoordinatorAckProgress } from './coordinator-membership.js'
import { creditsAcknowledgement } from './copy-proof.js'
import { forgetPeerRefusal } from './encryption-refusal.js'
import type { ReplicationEngine } from './engine.js'
import {
  acceptsBatchTerm,
  ensureAnchoredToCurrentTerm,
  handleHistoryRefusal,
  isAnchoredToCurrentTerm,
} from './history-anchor.js'
import { servesItsData } from './internal-types.js'
import { acknowledgement, isPositionReport, positionReport } from './position-report.js'
import { reportEngineError } from './report-error.js'
import { noteRestartReport } from './restart-proof.js'
import { abortTransactionStream, applyReceivedBatch } from './transaction-stream.js'
import { refreshTriggersAfterDdl } from './trigger-refresh.js'

function clockLeadMs(remoteHlc: string): number {
  return HLC.decode(remoteHlc).wallMs - Date.now()
}

function replicatesFrom(engine: ReplicationEngine, peer: NodeInfo): boolean {
  if (engine.isCoordinatorMode()) {
    return engine.coordinatorState?.currentPrimary?.nodeId === peer.id
  }
  return engine.config.topology.shouldAcceptFrom(peer.id, peer.role)
}

async function reportAppliedPosition(engine: ReplicationEngine, peer: NodeInfo, appliedSeq: bigint): Promise<void> {
  if ((appliedSeq === 0n && !engine.isCoordinatorMode()) || !replicatesFrom(engine, peer)) return
  if (!servesItsData(engine.syncState.phase) || !isAnchoredToCurrentTerm(engine)) return
  const term = engine.coordinatorState?.primaryTerm
  if (engine.isCoordinatorMode()) {
    if (engine.history.anchoredTerm !== term) return
    appliedSeq = await engine.log.getLastAppliedSeq(peer.id)
  }
  if (!servesItsData((await engine.log.getSyncState()).phase)) return
  if (!engine.running || !servesItsData(engine.syncState.phase) || term !== engine.coordinatorState?.primaryTerm) return
  if (engine.host && engine.config.transport.peers().get(peer.id) !== peer) return
  await engine.config.transport.sendAck(peer.id, positionReport(engine, appliedSeq))
}

function persistAckProgress(
  engine: ReplicationEngine,
  nodeId: string,
  ackedSeq: bigint,
  credited = true,
  releaseResume?: () => void,
): void {
  engine.log
    .setLastAppliedSeq(nodeId, ackedSeq)
    .then(() => {
      if (!credited) return
      releaseResume?.()
      return handleCoordinatorAckProgress(engine, nodeId, ackedSeq)
    })
    .catch((err: unknown) => {
      const wrappedErr = err instanceof Error ? err : new Error(String(err))
      engine.emitError({ error: wrappedErr, operation: 'ack-state-persist', peerId: nodeId, recoverable: true })
    })
}

export function wireTransportHandlers(engine: ReplicationEngine): void {
  const streams = new Map<string, object>()
  const receiveBatch = async (
    batch: ReplicationBatch,
    fromPeerId: string,
    stream: object | undefined,
  ): Promise<void> => {
    if (!engine.running) return
    if (engine.syncState.phase !== 'ready' && engine.syncState.phase !== 'catching-up') return

    try {
      if (batch.sourceNodeId !== fromPeerId) {
        throw new BatchValidationError(
          `Batch sourceNodeId '${batch.sourceNodeId}' does not match sender '${fromPeerId}'`,
        )
      }

      const knownPeers = engine.config.transport.peers()
      if (!knownPeers.has(fromPeerId)) {
        throw new BatchValidationError(`Batch from unknown peer: ${fromPeerId}`)
      }

      const peerInfo = knownPeers.get(fromPeerId)
      if (!peerInfo || !engine.config.topology.shouldAcceptFrom(fromPeerId, peerInfo.role)) {
        if (!engine.isCoordinatorMode()) {
          throw new ReplicationError(`Rejected batch from unauthorized peer: ${fromPeerId}`)
        }
      }

      await assertInboundCoordinatorMessage(engine, batch, fromPeerId, 'batch')
      if (!engine.running || !stream || streams.get(fromPeerId) !== stream || !acceptsBatchTerm(engine, batch)) return

      if (batch.changes.length > engine.maxBatchChanges) {
        throw new BatchValidationError(
          `Batch too large: ${batch.changes.length} changes exceeds max ${engine.maxBatchChanges}`,
        )
      }

      const lead = clockLeadMs(batch.hlcRange.max)
      if (lead > engine.maxClockDriftMs) {
        throw new BatchValidationError(
          `Peer ${fromPeerId} stamped this batch ${lead}ms ahead of the local clock, and this node refuses a lead above its maxClockDriftMs of ${engine.maxClockDriftMs}ms`,
        )
      }

      const applyResult = await applyReceivedBatch(engine, batch)
      if (!applyResult) return
      const { committed } = applyResult
      if (!applyResult.staged && applyResult.ddl) {
        if (applyResult.droppedTables.length > 0 && engine.tracker) {
          await engine.tracker.pruneDroppedTables(engine.writerConn, applyResult.droppedTables)
        }
        await refreshTriggersAfterDdl(engine)
      }

      if (!applyResult.staged && !applyResult.recorded) await engine.log.setLastAppliedSeq(fromPeerId, committed)
      engine.peerTracker.onBatchApplied(fromPeerId, batch.hlcRange.max)

      const previousApplied = engine.appliedSeqByPeer.get(fromPeerId) ?? 0n
      if (committed > previousApplied) {
        engine.appliedSeqByPeer.set(fromPeerId, committed)
      }

      if (committed > engine.highestSourceSeqSeen) {
        engine.highestSourceSeqSeen = committed
      }

      if (
        streams.get(fromPeerId) === stream &&
        (!engine.isCoordinatorMode() || batch.primaryTerm === engine.coordinatorState?.primaryTerm)
      )
        await engine.config.transport.sendAck(fromPeerId, acknowledgement(engine, batch.batchId, committed))
    } catch (err: unknown) {
      await abortTransactionStream(engine, fromPeerId)
      const wrappedErr = err instanceof Error ? err : new Error(String(err))
      engine.emitError({ error: wrappedErr, operation: 'batch-received', peerId: fromPeerId, recoverable: true })
      const reportPosition = err instanceof BatchValidationError || err instanceof HlcOverflowError
      if (reportPosition && engine.running && stream && streams.get(fromPeerId) === stream) {
        const applied = await engine.log.getLastAppliedSeq(fromPeerId).catch((cause: unknown) => {
          const error = cause instanceof Error ? cause : new Error(String(cause))
          engine.emitError({ error, operation: 'position-read', peerId: fromPeerId, recoverable: true })
        })
        if (
          applied !== undefined &&
          engine.running &&
          streams.get(fromPeerId) === stream &&
          (!engine.isCoordinatorMode() || batch.primaryTerm === engine.coordinatorState?.primaryTerm)
        )
          await engine.config.transport.sendAck(fromPeerId, positionReport(engine, applied)).catch(() => undefined)
      }
    }
  }

  const batchQueues = new Map<string, Promise<void>>()
  engine.config.transport.onBatchReceived((batch, fromPeerId) => {
    const stream = streams.get(fromPeerId)
    const received = (batchQueues.get(fromPeerId) ?? Promise.resolve()).then(() =>
      receiveBatch(batch, fromPeerId, stream),
    )
    const settled = received.catch(() => undefined)
    batchQueues.set(fromPeerId, settled)
    void settled.then(() => {
      if (batchQueues.get(fromPeerId) === settled) batchQueues.delete(fromPeerId)
    })
    return received
  })

  engine.config.transport.onAckReceived((ack, fromPeerId) => {
    if (!engine.running) return
    const stream = streams.get(fromPeerId)
    if (ack.nodeId !== fromPeerId) {
      engine.emitError({
        error: new ReplicationError(
          `Ack nodeId '${ack.nodeId}' does not match sender '${fromPeerId}'`,
          'ACK_NODE_ID_MISMATCH',
        ),
        operation: 'ack-identity-mismatch',
        peerId: fromPeerId,
        recoverable: true,
      })
      return
    }
    if (ack.ackedSeq < 0n) return
    if (engine.inSync.restartProof && isPositionReport(ack)) {
      const proof = engine.inSync.restartProof
      assertInboundCoordinatorMessage(engine, ack, fromPeerId, 'ack')
        .then(() => {
          if (engine.running && stream && streams.get(fromPeerId) === stream && engine.inSync.restartProof === proof)
            return noteRestartReport(engine, fromPeerId, ack.ackedSeq)
        })
        .catch((err: unknown) => reportEngineError(engine, err, 'restart-proof-report', true))
      return
    }
    if (ack.historyTerm !== undefined) return
    if (engine.syncState.phase !== 'ready' && engine.syncState.phase !== 'catching-up') return
    if (!engine.isCoordinatorMode()) {
      const pending = engine.peerTracker.getPeerState(fromPeerId)?.pendingBatches ?? 0
      if (isPositionReport(ack)) engine.peerTracker.resumeFrom(ack.nodeId, ack.ackedSeq)
      engine.peerTracker.onAckReceived(ack.nodeId, ack.ackedSeq)
      engine.senderLoop.noteAck(fromPeerId, isPositionReport(ack) ? 0 : pending)
      persistAckProgress(engine, ack.nodeId, ack.ackedSeq)
      return
    }
    const hold = isPositionReport(ack) ? engine.history.resumeHolds.get(fromPeerId) : undefined
    assertInboundCoordinatorMessage(engine, ack, fromPeerId, 'ack')
      .then(() => {
        if (
          !engine.running ||
          !stream ||
          stream !== streams.get(fromPeerId) ||
          ack.primaryTerm !== engine.coordinatorState?.primaryTerm ||
          !engine.coordinatorAuthority
        )
          return
        if ((engine.coordinatorState?.featureLevel ?? 0) >= 4) {
          const sent = engine.peerTracker
            .getPeerState(fromPeerId)
            ?.inFlightBatches.find(frame => frame.batchId === ack.batchId)
          if (
            isPositionReport(ack)
              ? ack.ackedSeq > engine.lastLocalSeq && ack.ackedSeq > engine.history.assignedBeforeTerm
              : !sent || ack.ackedSeq > sent.toSeq
          )
            return
        }
        const pending = engine.peerTracker.getPeerState(fromPeerId)?.pendingBatches ?? 0
        if (isPositionReport(ack)) engine.peerTracker.resumeFrom(ack.nodeId, ack.ackedSeq)
        const credited = creditsAcknowledgement(engine, ack)
        engine.peerTracker.onAckReceived(ack.nodeId, ack.ackedSeq, credited, ack.batchId)
        engine.senderLoop.noteAck(fromPeerId, isPositionReport(ack) ? 0 : pending)
        if (hold && credited && ack.ackedSeq >= hold.seq && ack.ackedSeq < engine.lastLocalSeq) engine.senderLoop.wake()
        persistAckProgress(
          engine,
          ack.nodeId,
          ack.ackedSeq,
          credited,
          hold && ack.ackedSeq >= hold.seq ? hold.release : undefined,
        )
      })
      .catch((err: unknown) => {
        const wrappedErr = err instanceof Error ? err : new Error(String(err))
        engine.emitError({ error: wrappedErr, operation: 'ack-received', peerId: fromPeerId, recoverable: true })
      })
  })

  if (engine.config.topology.canWrite() || engine.isCoordinatorMode()) {
    engine.config.transport.onForwardReceived(async (request, fromPeerId) => {
      if (engine.syncState.phase !== 'ready' && engine.syncState.phase !== 'catching-up') {
        throw new ReplicationError('Node is not ready to handle forwarded requests')
      }
      await assertInboundCoordinatorMessage(engine, request, fromPeerId, 'forward')
      assertNoRestartProofPending(engine)
      const knownPeers = engine.config.transport.peers()
      if (!knownPeers.has(fromPeerId)) {
        throw new ReplicationError(`Rejected forward from unknown peer: ${fromPeerId}`)
      }
      if (!engine.running || engine.database.closed) throw new ReplicationError('The replication group has closed')
      engine.backgroundWrites++
      try {
        const execute = () => engine.localExecutor.executeForwardedLocally(request.statements, request.writeConcern)
        const result = await (engine.host ? engine.host.writes.run(execute) : execute())
        return engine.decorate(result)
      } catch (err: unknown) {
        const wrappedErr = err instanceof Error ? err : new Error(String(err))
        engine.emitError({ error: wrappedErr, operation: 'forward-execution', peerId: fromPeerId, recoverable: true })
        throw wrappedErr
      } finally {
        engine.backgroundWrites--
      }
    })
  }

  engine.config.transport.onPeerConnected(peer => {
    engine.inSync.restartProof?.reports.delete(peer.id)
    const stream = {}
    streams.set(peer.id, stream)
    engine.peerTracker.addPeer(peer.id)
    if (engine.host) engine.senderLoop.connected(peer.id)
    engine.log
      .getPeerAckedSeq(peer.id)
      .then(async ackedSeq => {
        if (!engine.running || stream !== streams.get(peer.id)) return
        if (!engine.isCoordinatorMode()) engine.peerTracker.onAckReceived(peer.id, ackedSeq)
        if (!engine.isCoordinatorMode() || (!replicatesFrom(engine, peer) && ackedSeq === 0n))
          await engine.log.setLastAppliedSeq(peer.id, ackedSeq)
        if (stream !== streams.get(peer.id)) return
        await reportAppliedPosition(engine, peer, ackedSeq)
        if (
          engine.host &&
          engine.running &&
          streams.get(peer.id) === stream &&
          engine.coordinatorState?.currentPrimary?.nodeId === peer.id
        )
          ensureAnchoredToCurrentTerm(engine)
      })
      .catch((err: unknown) => {
        const wrappedErr = err instanceof Error ? err : new Error(String(err))
        engine.emitError({ error: wrappedErr, operation: 'peer-state-initialise', peerId: peer.id, recoverable: true })
      })
    if (engine.syncState.phase === 'pending') {
      engine.syncJoiner.initiateSync().catch((err: unknown) => {
        const wrappedErr = err instanceof Error ? err : new Error(String(err))
        engine.emitError({ error: wrappedErr, operation: 'sync-initiation', peerId: peer.id, recoverable: true })
      })
    }
  })

  engine.config.transport.onPeerDisconnected(peerId => {
    if (engine.host && engine.coordinatorState?.currentPrimary?.nodeId === peerId) engine.history.resumeRequest.clear()
    engine.inSync.restartProof?.reports.delete(peerId)
    streams.delete(peerId)
    void abortTransactionStream(engine, peerId)
    forgetPeerRefusal(engine, peerId)
    engine.peerTracker.removePeer(peerId)

    engine.syncServer.abortSessionsForPeer(peerId)

    if (
      engine.syncState.phase === 'syncing' &&
      engine.syncState.sourcePeerId === peerId &&
      engine.syncJoiner.sourceDisconnected()
    ) {
      engine.syncState.phase = 'pending'
      engine.syncState.sourcePeerId = null
      setForeignKeysEnabled(engine.writerConn, true).catch((err: unknown) => {
        const wrappedErr = err instanceof Error ? err : new Error(String(err))
        engine.emitError({ error: wrappedErr, operation: 'peer-disconnect-pragma-restore', peerId, recoverable: false })
      })
      engine.expectedBatchIndex.clear()
      engine.syncTableDigests.clear()
      engine.log.setSyncMeta('pending').catch((err: unknown) => {
        const wrappedErr = err instanceof Error ? err : new Error(String(err))
        engine.emitError({ error: wrappedErr, operation: 'sync-meta-write', peerId, recoverable: false })
      })
    }
  })

  engine.config.transport.onSyncRequested(async (request, fromPeerId) => {
    if (!engine.running) return
    await assertInboundCoordinatorMessage(engine, request, fromPeerId, 'sync-request')
    await engine.syncServer.handleSyncRequest(request, fromPeerId)
  })

  engine.config.transport.onSyncBatchReceived(async (batch, fromPeerId) => {
    if (!engine.running) return
    await assertInboundCoordinatorMessage(engine, batch, fromPeerId, 'sync-data')
    await engine.syncJoiner.handleSyncBatchReceived(batch, fromPeerId)
  })

  engine.config.transport.onSyncCompleteReceived(async (complete, fromPeerId) => {
    if (!engine.running) return
    await assertInboundCoordinatorMessage(engine, complete, fromPeerId, 'sync-data')
    await engine.syncJoiner.handleSyncCompleteReceived(complete, fromPeerId)
  })

  engine.config.transport.onSyncAckReceived((ack, fromPeerId) => {
    if (!engine.running) return
    if (engine.syncJoiner.isSourceRejection(ack, fromPeerId)) {
      engine.syncJoiner.handleSourceRejection(ack, fromPeerId)
      return
    }
    if (handleHistoryRefusal(engine, ack, fromPeerId)) return
    if (!engine.isCoordinatorMode()) {
      if (ack.joinerNodeId !== fromPeerId) {
        engine.emitError({
          error: new ReplicationError(
            `SyncAck joinerNodeId '${ack.joinerNodeId}' does not match sender '${fromPeerId}'`,
            'SYNC_ACK_NODE_ID_MISMATCH',
          ),
          operation: 'sync-ack-identity-mismatch',
          peerId: fromPeerId,
          recoverable: true,
        })
        return
      }
      engine.syncServer.handleSyncAckReceived(ack)
      return
    }
    assertInboundCoordinatorMessage(engine, ack, fromPeerId, 'ack')
      .then(() => {
        engine.syncServer.handleSyncAckReceived(ack)
      })
      .catch((err: unknown) => {
        const wrappedErr = err instanceof Error ? err : new Error(String(err))
        engine.emitError({ error: wrappedErr, operation: 'sync-ack-received', peerId: fromPeerId, recoverable: true })
      })
  })
}
