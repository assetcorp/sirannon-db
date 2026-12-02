import type {
  AckHandler,
  BatchHandler,
  ForwardHandler,
  PeerConnectedHandler,
  PeerDisconnectedHandler,
  SyncAckHandler,
  SyncBatchHandler,
  SyncCompleteHandler,
  SyncRequestHandler,
} from './peer-streams.js'

export class MessageHandlers {
  batchHandler: BatchHandler | null = null
  ackHandler: AckHandler | null = null
  forwardHandler: ForwardHandler | null = null
  peerConnectedHandler: PeerConnectedHandler | null = null
  peerDisconnectedHandler: PeerDisconnectedHandler | null = null
  syncRequestHandler: SyncRequestHandler | null = null
  syncBatchHandler: SyncBatchHandler | null = null
  syncCompleteHandler: SyncCompleteHandler | null = null
  syncAckHandler: SyncAckHandler | null = null

  onBatchReceived(handler: BatchHandler): void {
    this.batchHandler = handler
  }

  onAckReceived(handler: AckHandler): void {
    this.ackHandler = handler
  }

  onForwardReceived(handler: ForwardHandler): void {
    this.forwardHandler = handler
  }

  onSyncRequested(handler: SyncRequestHandler): void {
    this.syncRequestHandler = handler
  }

  onSyncBatchReceived(handler: SyncBatchHandler): void {
    this.syncBatchHandler = handler
  }

  onSyncCompleteReceived(handler: SyncCompleteHandler): void {
    this.syncCompleteHandler = handler
  }

  onSyncAckReceived(handler: SyncAckHandler): void {
    this.syncAckHandler = handler
  }

  onPeerConnected(handler: PeerConnectedHandler): void {
    this.peerConnectedHandler = handler
  }

  onPeerDisconnected(handler: PeerDisconnectedHandler): void {
    this.peerDisconnectedHandler = handler
  }
}
