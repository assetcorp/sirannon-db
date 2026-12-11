import type { ClientDuplexStream, ServerDuplexStream } from '@grpc/grpc-js'
import type { NodeInfo, TopologyRole } from '../../replication/types.js'
import type { ReplicationClient, ReplicationMessage, SyncMessage } from './generated/replication.js'

export interface PeerStreamEntry {
  replicateStream: ServerDuplexStream<ReplicationMessage, ReplicationMessage> | null
  syncStream: ServerDuplexStream<SyncMessage, SyncMessage> | null
}

export interface ClientPeerEntry {
  client: InstanceType<typeof ReplicationClient>
  replicateStream: ClientDuplexStream<ReplicationMessage, ReplicationMessage> | null
  syncStream: ClientDuplexStream<SyncMessage, SyncMessage> | null
}

export type BatchHandler = (
  batch: import('../../replication/types.js').ReplicationBatch,
  fromPeerId: string,
) => Promise<void>
export type AckHandler = (ack: import('../../replication/types.js').ReplicationAck, fromPeerId: string) => void
export type ForwardHandler = (
  request: import('../../replication/types.js').ForwardedTransaction,
  fromPeerId: string,
) => Promise<import('../../replication/types.js').ForwardedTransactionResult>
export type PeerConnectedHandler = (peer: NodeInfo) => void
export type PeerDisconnectedHandler = (peerId: string) => void
export type SyncRequestHandler = (
  request: import('../../replication/types.js').SyncRequest,
  fromPeerId: string,
) => Promise<void>
export type SyncBatchHandler = (
  batch: import('../../replication/types.js').SyncBatch,
  fromPeerId: string,
) => Promise<void>
export type SyncCompleteHandler = (
  complete: import('../../replication/types.js').SyncComplete,
  fromPeerId: string,
) => Promise<void>
export type SyncAckHandler = (ack: import('../../replication/types.js').SyncAck, fromPeerId: string) => void

export function replicateWriteStream(
  serverPeerStreams: ReadonlyMap<string, PeerStreamEntry>,
  clientPeerStreams: ReadonlyMap<string, ClientPeerEntry>,
  peerId: string,
):
  | ServerDuplexStream<ReplicationMessage, ReplicationMessage>
  | ClientDuplexStream<ReplicationMessage, ReplicationMessage>
  | null {
  return serverPeerStreams.get(peerId)?.replicateStream ?? clientPeerStreams.get(peerId)?.replicateStream ?? null
}

export function syncWriteStream(
  serverPeerStreams: ReadonlyMap<string, PeerStreamEntry>,
  clientPeerStreams: ReadonlyMap<string, ClientPeerEntry>,
  peerId: string,
): ServerDuplexStream<SyncMessage, SyncMessage> | ClientDuplexStream<SyncMessage, SyncMessage> | null {
  return serverPeerStreams.get(peerId)?.syncStream ?? clientPeerStreams.get(peerId)?.syncStream ?? null
}

export function peerIdForServerStream(
  serverPeerStreams: ReadonlyMap<string, PeerStreamEntry>,
  entry: PeerStreamEntry,
): string | null {
  for (const [peerId, candidate] of serverPeerStreams) {
    if (candidate === entry) return peerId
  }
  return null
}

export function registerPeer(
  connectedPeers: Map<string, NodeInfo>,
  peerConnectedHandler: PeerConnectedHandler | null,
  nodeId: string,
  role: TopologyRole,
  metadata: Partial<
    Pick<NodeInfo, 'groupId' | 'primaryTerm' | 'protocolVersion' | 'encrypted' | 'historyTermReports'>
  > = {},
): void {
  if (connectedPeers.has(nodeId)) return
  const peerInfo: NodeInfo = {
    id: nodeId,
    groupId: metadata.groupId,
    role,
    primaryTerm: metadata.primaryTerm,
    protocolVersion: metadata.protocolVersion,
    encrypted: metadata.encrypted === true,
    historyTermReports: metadata.historyTermReports === true,
    joinedAt: Date.now(),
    lastSeenAt: Date.now(),
    lastAckedSeq: 0n,
  }
  connectedPeers.set(nodeId, peerInfo)
  peerConnectedHandler?.(peerInfo)
}

/**
 * Reports that a connected peer opened a new replication stream in place of the one that this node held, so that the
 * node treats the peer as disconnected and lets the next registration report it connected again. A new stream from a
 * connected peer comes from a process that restarted or reconnected, so whatever the old stream carried no longer
 * describes the peer.
 *
 * @param connectedPeers - The peers that this node holds as connected.
 * @param peerDisconnectedHandler - The handler that this node calls when a peer disconnects.
 * @param nodeId - The peer's node ID.
 *
 * @internal
 */
export function restartPeerConnection(
  connectedPeers: Map<string, NodeInfo>,
  peerDisconnectedHandler: PeerDisconnectedHandler | null,
  nodeId: string,
): void {
  if (!connectedPeers.delete(nodeId)) return
  peerDisconnectedHandler?.(nodeId)
}

export function removePeer(
  connectedPeers: Map<string, NodeInfo>,
  serverPeerStreams: Map<string, PeerStreamEntry>,
  peerDisconnectedHandler: PeerDisconnectedHandler | null,
  nodeId: string,
): void {
  if (!connectedPeers.has(nodeId)) return
  connectedPeers.delete(nodeId)
  serverPeerStreams.delete(nodeId)
  peerDisconnectedHandler?.(nodeId)
}
