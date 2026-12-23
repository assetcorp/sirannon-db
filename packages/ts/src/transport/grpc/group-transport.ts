import { randomUUID } from 'node:crypto'
import type { SirannonError } from '../../core/errors.js'
import { ReplicationError, TransportError } from '../../replication/errors.js'
import type { PageGroup } from '../../replication/pages/group.js'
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
import type { GroupOpen, PagePart, ReplicationMessage } from './generated/replication.js'
import { checkGroupBatchSize, checkPageSize } from './group-message-size.js'
import type { NodeTransport } from './node-transport.js'
import { DEFAULT_FORWARD_DEADLINE_MS } from './options.js'
import { GrpcReplicationTransport } from './transport.js'

const FIRST_RETRY_MS = 250
const MAX_RETRY_MS = 8000

export class GroupTransport extends GrpcReplicationTransport {
  pages?: Pick<PageGroup, 'active' | 'copies' | 'commit' | 'compaction' | 'history'>
  readonly compactPeers = new Set<string>()
  readonly remoteIds = new Map<string, string>()
  readonly offers = new Map<string, string>()
  private readonly retries = new Map<string, { delay: number; timer?: ReturnType<typeof setTimeout> }>()
  private readonly pending = new Map<string, { count: number; draining: boolean }>()
  constructor(
    private readonly host: NodeTransport,
    readonly group: string,
    readonly member: (id: string) => boolean,
    private readonly window: number,
    readonly sizeLimit: number,
    private readonly needsGroup: () => boolean,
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
    for (const peer of this.retries.keys()) this.cancelRetry(peer)
    await this.host.detach(this)
  }
  override setPeerEndpoints(): void {
    this.host.refreshGroup(this)
  }
  cancelRetry(peer: string): void {
    clearTimeout(this.retries.get(peer)?.timer)
    this.retries.delete(peer)
  }
  private retry(peer: string): void {
    if (!this.connected || !this.host.linked(peer) || !this.member(peer)) return
    const previous = this.retries.get(peer)
    if (previous?.timer) return
    const delay = previous ? Math.min(MAX_RETRY_MS, previous.delay * 2) : FIRST_RETRY_MS
    const timer = setTimeout(
      () => {
        this.retries.set(peer, { delay })
        if (this.needsGroup()) this.offer(peer)
      },
      delay * (0.75 + Math.random() * 0.25),
    )
    timer.unref()
    this.retries.set(peer, { delay, timer })
  }
  offer(peer: string): void {
    const lease = this.host.lease()
    if (
      !this.connected ||
      !lease ||
      !this.host.linked(peer) ||
      !this.member(peer) ||
      this.offers.has(peer) ||
      this.pending.get(peer)?.draining ||
      this.retries.get(peer)?.timer
    )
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
          liveCompaction: true,
        },
      })
      .catch(() => {
        if (this.offers.get(peer) !== openId) return
        this.offers.delete(peer)
        this.retry(peer)
      })
  }
  opened(peer: string, frame: GroupOpen, offer = true): void {
    const opening = this.host.validateOpening(peer, frame)
    if (this.remoteIds.has(peer) && this.remoteIds.get(peer) !== frame.openId) this.forget(peer, false)
    if (!this.member(peer) || !opening) {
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
    if (offer) {
      const retry = this.retries.get(peer)
      if (retry?.timer) {
        clearTimeout(retry.timer)
        retry.timer = undefined
      }
      this.offer(peer)
    }
    this.remoteIds.set(peer, frame.openId)
    if (frame.liveCompaction) this.compactPeers.add(peer)
    const now = Date.now()
    const info = {
      id: peer,
      role: opening.role,
      groupId: this.group,
      primaryTerm: frame.primaryTerm,
      protocolVersion: frame.protocolVersion,
      encrypted: frame.encrypted,
      historyTermReports: frame.historyTermReports === true,
      joinedAt: now,
      lastSeenAt: now,
      lastAckedSeq: 0n,
      sessionLeaseId: opening.lease,
    } as const
    this.connectedPeers.set(peer, info)
    this.peerConnectedHandler?.(info)
  }
  forget(peer: string, clearOffer = true): void {
    const connected = this.connectedPeers.get(peer)
    if (connected && Date.now() - connected.joinedAt >= MAX_RETRY_MS) this.cancelRetry(peer)
    if (this.pages?.active()) this.pending.delete(peer)
    if (clearOffer) this.offers.delete(peer)
    this.remoteIds.delete(peer)
    this.compactPeers.delete(peer)
    const pending = this.pending.get(peer)
    if (pending) pending.draining = false
    this.host.copies?.closeGroup(this.group, peer)
    if (this.connectedPeers.delete(peer)) this.peerDisconnectedHandler?.(peer)
    if (clearOffer && this.connected) {
      this.retry(peer)
      if (connected) this.host.groupChanged?.(this.group)
    }
  }
  pageTerm(term?: bigint): void {
    if (this.localPrimaryTerm !== term) this.host.copies.closeGroup(this.group)
    this.localPrimaryTerm = term
    this.pending.clear()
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
  newerTerm(
    peer: string,
    frame: { groupId: string; primaryTerm: bigint },
    direction: 'sync-request' | 'ack' | 'sync-data',
  ) {
    if (!this.pages || this.localPrimaryTerm === undefined || frame.primaryTerm <= this.localPrimaryTerm) return false
    this.pages.copies.newerTerm(peer, frame, direction)
    return true
  }
  receive(peer: string, message: ReplicationMessage): Promise<void> | void {
    if (!this.admitted(peer)) return
    const active = this.pages?.active() ?? false
    const compact = message.compactPart ?? message.compactAck ?? message.compactCancel ?? message.compactCommit
    if (compact || message.pagePart) {
      const frame = message.pagePart ?? compact
      if (frame && this.newerTerm(peer, frame, message.compactAck ? 'ack' : 'sync-data')) return
      if (frame && this.localPrimaryTerm !== undefined && frame.primaryTerm < this.localPrimaryTerm) return
      if (!active || this.host.legacyPeer(peer) || (compact && !this.compactPeers.has(peer)))
        return void this.refusePeer(peer, new ReplicationError('Unexpected page transfer'))
      const part = message.pagePart ?? message.compactCommit
      if (part) return this.receivePart(peer, message, part)
      try {
        if (message.compactPart) checkPageSize(message, this.sizeLimit)
        this.pages?.compaction.receive(peer, message)
      } catch {
        void this.refusePeer(peer, new ReplicationError('Invalid compaction message'))
      }
      return
    }
    if (message.ack) {
      if (active && this.newerTerm(peer, message.ack, 'ack')) return
      if (active !== (message.ack.commitId !== undefined)) return
      this.ackHandler?.(fromAckPayload(message.ack), peer)
      return
    }
    if (!message.batch || active) return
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
  private receivePart(peer: string, message: ReplicationMessage, part: PagePart): Promise<void> | void {
    const opening = this.remoteIds.get(peer)
    const pages = this.pages
    if (!opening || !pages) return
    try {
      checkPageSize(message, this.sizeLimit)
      const pending = this.pending.get(peer) ?? { count: 0, draining: false }
      if (part.partIndex === 0n) {
        if (pending.count >= this.window) throw new ReplicationError('The peer exceeded the group receive window')
        pending.count++
        this.pending.set(peer, pending)
      }
      const saved = pages
        .commit(peer, part, !!message.compactCommit)
        .then(() => {
          if (part.last && --pending.count === 0 && this.pending.get(peer) === pending) this.pending.delete(peer)
        })
        .catch(() => {
          if (opening === this.remoteIds.get(peer) && part.primaryTerm === this.localPrimaryTerm)
            void this.refusePeer(peer, new ReplicationError('Page transfer failed'))
        })
      if (!part.last) return saved
    } catch (error) {
      void this.refusePeer(
        peer,
        error instanceof ReplicationError ? error : new ReplicationError('Invalid page transfer'),
      )
    }
  }
  sendCompact(peer: string, message: ReplicationMessage) {
    if (!this.compactPeers.has(peer))
      return Promise.reject(new TransportError('The peer cannot compact a live database'))
    return this.host.send(peer, this.group, message)
  }
  sendPage(peer: string, part: PagePart): Promise<void> {
    return part.requestId
      ? this.host.copies.send(this, peer, part.requestId, { pagePart: part })
      : this.host.send(peer, this.group, { pagePart: part })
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
