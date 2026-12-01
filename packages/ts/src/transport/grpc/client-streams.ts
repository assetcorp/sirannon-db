import type { ClientDuplexStream, ClientOptions } from '@grpc/grpc-js'
import type { TopologyRole } from '../../replication/types.js'
import {
  claimEndpoint,
  noteEndpointReachable,
  noteEndpointRefused,
  noteEndpointServing,
  registerEndpointAbort,
  releaseEndpoint,
  scheduleEndpointRedial,
} from './client-reconnect.js'
import {
  fromAckPayload,
  fromBatchPayload,
  fromSyncAckPayload,
  fromSyncBatchPayload,
  fromSyncCompletePayload,
  fromSyncRequestPayload,
} from './codec.js'
import { ReplicationClient, type ReplicationMessage, type SyncMessage } from './generated/replication.js'
import { buildChannelCreds } from './grpc-credentials.js'
import { localHello, peerHelloFields } from './hello.js'
import { grpcMessageLimits } from './options.js'
import { refusalCodeOf } from './peer-refusal.js'
import { type ClientPeerEntry, registerPeer, removePeer } from './peer-streams.js'
import type { GrpcReplicationTransport } from './transport.js'

function cancelQuietly(stream: Pick<ClientDuplexStream<never, never>, 'cancel'>): void {
  try {
    stream.cancel()
  } catch {}
}

export function connectToEndpoint(t: GrpcReplicationTransport, endpoint: string): void {
  if (!t.connected) return
  if (!claimEndpoint(t, endpoint)) return

  const channelCreds = buildChannelCreds(t.options)
  const clientOpts: Partial<ClientOptions> = {
    ...grpcMessageLimits(t.maxChangeBytes),
    'grpc.keepalive_time_ms': t.timing.keepaliveIntervalMs,
    'grpc.keepalive_timeout_ms': t.timing.keepaliveTimeoutMs,
    'grpc.keepalive_permit_without_calls': 1,
    'grpc.use_local_subchannel_pool': 1,
  }
  const client = new ReplicationClient(endpoint, channelCreds, clientOpts)

  const replicateStream = client.replicate()
  const syncStream = client.sync()

  const entry: ClientPeerEntry = {
    client,
    replicateStream,
    syncStream,
  }

  let replicatePeerId: string | null = null
  let syncPeerId: string | null = null
  let closed = false
  let helloDeadline: ReturnType<typeof setTimeout> | null = null

  const teardown = (): void => {
    if (closed) return
    closed = true
    if (helloDeadline !== null) clearTimeout(helloDeadline)
    helloDeadline = null
    releaseEndpoint(t, endpoint)

    const peerId = replicatePeerId ?? syncPeerId
    if (peerId !== null && t.clientPeerStreams.get(peerId) === entry) {
      t.clientPeerStreams.delete(peerId)
      removePeer(t.connectedPeers, t.serverPeerStreams, t.peerDisconnectedHandler, peerId)
    }
    entry.replicateStream = null
    entry.syncStream = null

    cancelQuietly(replicateStream)
    cancelQuietly(syncStream)
    client.close()

    scheduleEndpointRedial(t, endpoint, () => {
      connectToEndpoint(t, endpoint)
    })
  }

  registerEndpointAbort(t, endpoint, teardown)

  const endOnError = (err: unknown): void => {
    if (!closed && refusalCodeOf(err) !== null) noteEndpointRefused(t, endpoint)
    teardown()
  }

  const settleHelloDeadline = (): void => {
    if (replicatePeerId === null || syncPeerId === null || helloDeadline === null) return
    clearTimeout(helloDeadline)
    helloDeadline = null
  }

  helloDeadline = setTimeout(teardown, t.timing.helloTimeoutMs)
  const hello = localHello(t)
  replicateStream.write({ hello })
  syncStream.write({ hello })

  replicateStream.on('data', (msg: ReplicationMessage) => {
    if (replicatePeerId === null) {
      if (!msg.hello || !t.validateTlsIdentity(replicateStream, msg.hello.nodeId)) {
        teardown()
        return
      }
      replicatePeerId = msg.hello.nodeId
      const peerRole = msg.hello.role as TopologyRole
      t.clientPeerStreams.set(replicatePeerId, entry)
      noteEndpointReachable(t, endpoint)
      settleHelloDeadline()
      registerPeer(t.connectedPeers, t.peerConnectedHandler, replicatePeerId, peerRole, peerHelloFields(msg.hello))
      return
    }

    if (msg.batch) {
      noteEndpointServing(t, endpoint)
      t.batchHandler?.(fromBatchPayload(msg.batch), replicatePeerId).catch(() => {})
    } else if (msg.ack) {
      t.ackHandler?.(fromAckPayload(msg.ack), replicatePeerId)
    }
  })

  replicateStream.on('end', teardown)
  replicateStream.on('error', endOnError)

  syncStream.on('data', (msg: SyncMessage) => {
    if (syncPeerId === null) {
      if (!msg.hello || !t.validateTlsIdentity(syncStream, msg.hello.nodeId)) {
        teardown()
        return
      }
      syncPeerId = msg.hello.nodeId
      settleHelloDeadline()
      return
    }

    if (msg.syncBatch || msg.syncComplete) noteEndpointServing(t, endpoint)
    if (msg.syncRequest) {
      t.syncRequestHandler?.(fromSyncRequestPayload(msg.syncRequest), syncPeerId).catch(() => {})
    } else if (msg.syncBatch) {
      t.syncBatchHandler?.(fromSyncBatchPayload(msg.syncBatch), syncPeerId).catch(() => {})
    } else if (msg.syncComplete) {
      t.syncCompleteHandler?.(fromSyncCompletePayload(msg.syncComplete), syncPeerId).catch(() => {})
    } else if (msg.syncAck) {
      t.syncAckHandler?.(fromSyncAckPayload(msg.syncAck), syncPeerId)
    }
  })

  syncStream.on('end', teardown)
  syncStream.on('error', endOnError)
}
