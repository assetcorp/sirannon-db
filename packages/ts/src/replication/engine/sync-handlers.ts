import { ReplicationError } from '../errors.js'
import { pageGroups } from '../pages/registry.js'
import { assertInboundCoordinatorMessage } from './coordinator-authority.js'
import type { ReplicationEngine } from './engine.js'
import { handleHistoryRefusal } from './history-anchor.js'
import { reportEngineError } from './report-error.js'

/**
 * Receives copies and resume requests for this group's replication protocol.
 * @param engine - The engine that serves the group.
 * @internal
 */
export function registerSyncHandlers(engine: ReplicationEngine) {
  const pages = () => {
    const group = pageGroups.get(engine)
    return group?.active() || engine.coordinatorState?.pageUpgrade ? group : undefined
  }
  engine.config.transport.onSyncRequested(async (request, fromPeerId) => {
    if (!engine.running) return
    const group = pages()
    if (group) return group.copies.serve(fromPeerId, request)
    if (request.commitId !== undefined || request.sequence !== undefined)
      throw new ReplicationError('Unexpected page position')
    await assertInboundCoordinatorMessage(engine, request, fromPeerId, 'sync-request')
    await engine.syncServer.handleSyncRequest(request, fromPeerId)
  })

  engine.config.transport.onSyncBatchReceived(async (batch, fromPeerId) => {
    if (!engine.running) return
    if (pages()) throw new ReplicationError('Unexpected table transfer')
    await assertInboundCoordinatorMessage(engine, batch, fromPeerId, 'sync-data')
    await engine.syncJoiner.handleSyncBatchReceived(batch, fromPeerId)
  })

  engine.config.transport.onSyncCompleteReceived(async (complete, fromPeerId) => {
    if (!engine.running) return
    const group = pages()
    if (group)
      return group.copies.complete(fromPeerId, complete).catch(error => {
        reportEngineError(engine, error, 'page-copy', true)
        throw error
      })
    if (complete.commitId !== undefined) throw new ReplicationError('Unexpected page transfer')
    await assertInboundCoordinatorMessage(engine, complete, fromPeerId, 'sync-data')
    await engine.syncJoiner.handleSyncCompleteReceived(complete, fromPeerId)
  })

  engine.config.transport.onSyncAckReceived((ack, fromPeerId) => {
    if (!engine.running) return
    const group = pages()
    if (group) return group.copies.acknowledge(fromPeerId, ack)
    if (ack.partIndex !== undefined) return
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
