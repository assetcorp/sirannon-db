import { randomUUID } from 'node:crypto'
import type { SirannonError } from '../../core/errors.js'
import { ReplicationError, TransportError } from '../../replication/errors.js'
import type {
  ForwardedTransaction,
  ReplicationAck,
  ReplicationBatch,
  SyncAck,
  SyncBatch,
  SyncComplete,
  SyncRequest,
  TransportConfig,
} from '../../replication/types.js'
import {
  fromAckPayload,
  fromBatchPayload,
  toAckPayload,
  toBatchPayload,
  toSyncAckPayload,
  toSyncBatchPayload,
  toSyncCompletePayload,
  toSyncRequestPayload,
} from './codec.js'
import { forwardOverRpc } from './forward-rpc.js'
import type { GroupOpen, ReplicationMessage } from './generated/replication.js'
import { checkGroupBatchSize } from './group-message-size.js'
import type { NodeTransport } from './node-transport.js'
import { DEFAULT_FORWARD_DEADLINE_MS } from './options.js'
import { GrpcReplicationTransport } from './transport.js'

export class GroupTransport extends GrpcReplicationTransport {
  readonly remoteIds = new Map<string, string>()
  readonly offers = new Map<string, string>()
  private readonly pending = new Map<string, { count: number; draining: boolean }>()
  constructor(
    private readonly host: NodeTransport,
    readonly group: string,
    readonly member: (id: string) => boolean,
    private readonly window: number,
    private readonly sizeLimit: number,
  ) {
    super(host.options)
  }

  override async connect(id: string, config: TransportConfig): Promise<void> {
    this.localNodeId = id
    this.localGroupId = this.group
    this.localRole = config.localRole ?? 'replica'
    this.localPrimaryTerm = config.primaryTerm
    this.localProtocolVersion = config.protocolVersion
    this.localEncrypted = config.encrypted === true
    this.connected = true
    this.host.attach(this)
  }
  override async disconnect(): Promise<void> {
    if (!this.connected) return
    this.connected = false
    await this.host.detach(this)
  }
  override setPeerEndpoints(): void {
    this.host.refreshGroup(this)
  }
  offer(peer: string): void {
    const lease = this.host.lease()
    if (!this.connected || !lease || !this.member(peer) || this.offers.has(peer) || this.pending.get(peer)?.draining)
      return
    const openId = lease + '/' + randomUUID()
    this.offers.set(peer, openId)
    void this.host
      .send(peer, this.group, {
        groupOpen: {
          groupId: this.group,
          openId,
          role: this.localRole,
          primaryTerm: this.localPrimaryTerm ?? 0n,
          protocolVersion: this.localProtocolVersion ?? '',
          encrypted: this.localEncrypted,
          historyTermReports: true,
        },
      })
      .catch(() => {
        if (this.offers.get(peer) === openId) this.offers.delete(peer)
      })
  }
  opened(peer: string, frame: GroupOpen, offer = true): void {
    const lease = this.host.peerLease(peer)
    if (this.remoteIds.has(peer) && this.remoteIds.get(peer) !== frame.openId) this.forget(peer, false)
    if (
      !this.member(peer) ||
      !lease ||
      !frame.openId.startsWith(lease + '/') ||
      !/^[0-9a-f-]{36}$/.test(frame.openId.slice(lease.length + 1)) ||
      (frame.role !== 'primary' && frame.role !== 'replica')
    ) {
      this.host.reject(
        peer,
        this.group,
        frame.openId,
        'TOPOLOGY_ERROR',
        'The peer is not a group member with a live session',
      )
      return
    }
    if (this.localEncrypted && !frame.encrypted) {
      this.host.reject(
        peer,
        this.group,
        frame.openId,
        'ENCRYPTION_REQUIRED',
        'This replica must hold an encrypted database',
      )
      return
    }
    if (this.remoteIds.get(peer) === frame.openId) return
    if (this.pending.get(peer)?.draining) {
      this.host.reject(peer, this.group, frame.openId, 'REPLICATION_ERROR', 'The previous batches have not settled')
      return
    }
    this.forget(peer, false)
    if (offer) this.offer(peer)
    this.remoteIds.set(peer, frame.openId)
    const now = Date.now()
    const info = {
      id: peer,
      role: frame.role,
      groupId: this.group,
      primaryTerm: frame.primaryTerm,
      protocolVersion: frame.protocolVersion,
      encrypted: frame.encrypted,
      historyTermReports: frame.historyTermReports === true,
      joinedAt: now,
      lastSeenAt: now,
      lastAckedSeq: 0n,
      sessionLeaseId: lease,
    } as const
    this.connectedPeers.set(peer, info)
    this.peerConnectedHandler?.(info)
  }
  forget(peer: string, clearOffer = true): void {
    if (clearOffer) this.offers.delete(peer)
    this.remoteIds.delete(peer)
    const pending = this.pending.get(peer)
    if (pending) pending.draining = false
    this.host.copies?.closeGroup(this.group, peer)
    if (this.connectedPeers.delete(peer)) this.peerDisconnectedHandler?.(peer)
  }
  admitted(peer: string): boolean {
    const info = this.connectedPeers.get(peer)
    return (
      !!info &&
      !!this.host.lease() &&
      info.sessionLeaseId === this.host.peerLease(peer) &&
      this.member(peer) &&
      (!this.localEncrypted || info.encrypted)
    )
  }
  receive(peer: string, message: ReplicationMessage): void {
    if (!this.admitted(peer)) return
    if (message.ack) {
      this.ackHandler?.(fromAckPayload(message.ack), peer)
      return
    }
    if (!message.batch) return
    try {
      checkGroupBatchSize(message, this.sizeLimit)
    } catch (error) {
      void this.refusePeer(
        peer,
        error instanceof ReplicationError ? error : new ReplicationError('Invalid change in replication batch'),
      )
      return
    }
    const pending = this.pending.get(peer) ?? { count: 0, draining: false }
    if (pending.count >= this.window) {
      void this.refusePeer(peer, new ReplicationError('The peer exceeded the group receive window'))
      pending.draining = true
      this.pending.set(peer, pending)
      return
    }
    const batch = fromBatchPayload(message.batch)
    pending.count++
    this.pending.set(peer, pending)
    Promise.resolve(this.batchHandler?.(batch, peer))
      .finally(() => {
        if (--pending.count !== 0 || this.pending.get(peer) !== pending) return
        this.pending.delete(peer)
        if (pending.draining && this.connected) {
          if (this.host.legacyPeer(peer)) this.host.refreshGroup(this)
          else this.offer(peer)
        }
      })
      .catch(() => undefined)
  }
  override async refusePeer(peer: string, error: SirannonError): Promise<void> {
    const id = this.remoteIds.get(peer)
    if (id) this.host.reject(peer, this.group, id, error.code, error.message)
    this.forget(peer)
  }
  override send(peer: string, batch: ReplicationBatch): Promise<void> {
    return this.host.send(peer, this.group, { batch: toBatchPayload(batch) })
  }
  override sendAck(peer: string, ack: ReplicationAck): Promise<void> {
    return this.host.send(peer, this.group, { ack: toAckPayload(ack) })
  }
  override forward(peer: string, request: ForwardedTransaction) {
    if (!this.admitted(peer)) return Promise.reject(new TransportError('The group is closed on this peer'))
    return forwardOverRpc(
      { client: this.host.client(peer) },
      request,
      this.options.forwardDeadlineMs ?? DEFAULT_FORWARD_DEADLINE_MS,
      this.localNodeId,
    )
  }
  override requestSync(peer: string, request: SyncRequest) {
    return this.host.copies.request(this, peer, toSyncRequestPayload(request))
  }
  override sendSyncBatch(peer: string, batch: SyncBatch) {
    return this.host.copies.send(this, peer, batch.requestId, { syncBatch: toSyncBatchPayload(batch) })
  }
  override sendSyncComplete(peer: string, complete: SyncComplete) {
    return this.host.copies.send(this, peer, complete.requestId, { syncComplete: toSyncCompletePayload(complete) })
  }
  override sendSyncAck(peer: string, ack: SyncAck) {
    return this.host.copies.send(this, peer, ack.requestId, { syncAck: toSyncAckPayload(ack) })
  }
  override resolveForwardPeerId(call: Parameters<GrpcReplicationTransport['resolveForwardPeerId']>[0]): string | null {
    const peer = this.host.identify(call)
    return peer && this.admitted(peer) ? peer : null
  }
}
