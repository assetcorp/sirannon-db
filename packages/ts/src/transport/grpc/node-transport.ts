import { type Metadata, Server, type ServerDuplexStream, type ServerUnaryCall, status } from '@grpc/grpc-js'
import { HealthImplementation } from 'grpc-health-check'
import { BATCH_ENVELOPE_BYTES, DEFAULT_MAX_CHANGE_BYTES } from '../../core/sync/change-bytes.js'
import type { ClusterRecords } from '../../replication/coordinator/cluster-records.js'
import { TransportError } from '../../replication/errors.js'
import { resolveConnectionTiming } from './connection-timing.js'
import type {
  ForwardRequest,
  ForwardResponse,
  GroupOpen,
  Hello,
  ReplicationClient,
  ReplicationMessage,
  SyncMessage,
} from './generated/replication.js'
import { groupService } from './group-message-size.js'
import { type Duplex, GroupScheduler } from './group-scheduler.js'
import type { GroupTransport } from './group-transport.js'
import { buildChannelCreds, buildServerCreds } from './grpc-credentials.js'
import { LegacyGroupStreams } from './legacy-group-streams.js'
import { NodeCopies } from './node-copies.js'
import { type GrpcReplicationOptions, grpcMessageLimits, SERVICE_NAME } from './options.js'
import { peerCertificateCommonName } from './peer-identity.js'
import { bindEveryAddress } from './server-bind.js'
import { shutdownGrpcServer } from './server-shutdown.js'
import { handleForwardCall } from './server-streams.js'

interface MachinePeer {
  endpoint: string
  lease: string
  client?: ReplicationClient
  link?: GroupScheduler
  legacy?: boolean
  dialling: boolean
  retry?: ReturnType<typeof setTimeout>
}
interface PeerCall {
  getAuthContext(): unknown
  getPeer(): string
  metadata?: Metadata
}

export class NodeTransport {
  activate?: (groupId: string, peer: string) => void
  peerLost?: (groupId: string, peer: string) => void
  groupChanged?: (groupId: string) => void
  readonly groups = new Map<string, GroupTransport>()
  readonly copies: NodeCopies
  readonly queueBudget: { data: number; control: number }
  private readonly rpc = groupService()
  private readonly peers = new Map<string, MachinePeer>()
  private readonly legacy = new LegacyGroupStreams(this)
  private readonly server: Server
  private stopped = false
  private localLease: string | null = null
  port = 0
  readonly helloTimeout: number
  private readonly limits: Record<string, number>
  constructor(
    readonly nodeId: string,
    readonly options: GrpcReplicationOptions,
    readonly lease: () => string | null,
    maxChangeBytes: number,
    capacity: number,
  ) {
    if (!options.insecure && !options.tlsCaCert)
      throw new TransportError('A shared replication node requires a certificate authority for mutual TLS')
    const timing = resolveConnectionTiming(options)
    this.queueBudget = {
      data: Math.max(DEFAULT_MAX_CHANGE_BYTES, maxChangeBytes) + BATCH_ENVELOPE_BYTES,
      control: DEFAULT_MAX_CHANGE_BYTES + BATCH_ENVELOPE_BYTES,
    }
    this.helloTimeout = timing.helloTimeoutMs
    this.limits = {
      ...grpcMessageLimits(maxChangeBytes),
      'grpc.keepalive_time_ms': timing.keepaliveIntervalMs,
      'grpc.keepalive_timeout_ms': timing.keepaliveTimeoutMs,
    }
    this.server = new Server(this.limits)
    this.copies = new NodeCopies(this, capacity)
  }
  async start(): Promise<void> {
    new HealthImplementation({ [SERVICE_NAME]: 'SERVING', '': 'SERVING' }).addToServer(this.server)
    this.server.addService(this.rpc.service, {
      replicate: (call: ServerDuplexStream<ReplicationMessage, ReplicationMessage>) => this.accept(call),
      sync: (call: ServerDuplexStream<SyncMessage, SyncMessage>) => this.copies.accept(call),
      forward: (
        call: ServerUnaryCall<ForwardRequest, ForwardResponse>,
        cb: Parameters<typeof handleForwardCall>[2],
      ) => {
        const group = this.groups.get(call.request.groupId)
        if (group) handleForwardCall(group, call, cb)
        else cb({ code: status.NOT_FOUND, message: 'The forwarding group is not attached' })
      },
    })
    this.port = await bindEveryAddress(
      this.server,
      this.options.host ?? '0.0.0.0',
      this.options.port ?? 0,
      buildServerCreds(this.options),
    )
  }
  private hello(): Hello {
    return {
      nodeId: this.nodeId,
      groupId: '',
      primaryTerm: 0n,
      role: '',
      protocolVersion: '',
      encrypted: false,
      multiplexing: true,
    }
  }
  authenticates(call: { getAuthContext(): unknown }, id: string): boolean {
    return (
      this.peers.has(id) && (this.options.insecure === true || peerCertificateCommonName(this.options, call) === id)
    )
  }
  identify(call: PeerCall): string | null {
    const id = this.options.insecure
      ? call.metadata?.get('sirannon-node-id')[0]
      : peerCertificateCommonName(this.options, call)
    return typeof id === 'string' && this.peers.has(id) ? id : null
  }
  peerLease(peer: string): string | undefined {
    return this.peers.get(peer)?.lease
  }
  validateOpening(peer: string, frame: GroupOpen): { lease: string; role: 'primary' | 'replica' } | undefined {
    const lease = this.peerLease(peer)
    if (
      lease &&
      frame.openId.startsWith(lease + '/') &&
      /^[0-9a-f-]{36}$/.test(frame.openId.slice(lease.length + 1)) &&
      (frame.role === 'primary' || frame.role === 'replica')
    )
      return { lease, role: frame.role }
  }
  update(records: ClusterRecords): void {
    if (this.stopped) return
    const lease = this.lease()
    if (this.localLease !== lease) {
      this.localLease = lease
      for (const [id, p] of this.peers) {
        this.peers.delete(id)
        this.drop(id, p)
      }
    }
    if (!lease) return
    for (const [id, p] of this.peers) {
      const session = records.sessions.get(id)
      if (!session || session.lease.id !== p.lease || session.replicationEndpoint !== p.endpoint) {
        this.peers.delete(id)
        this.drop(id, p)
      }
    }
    for (const [id, session] of records.sessions) {
      if (id === this.nodeId || !session.replicationEndpoint || this.peers.has(id)) continue
      const p: MachinePeer = { endpoint: session.replicationEndpoint, lease: session.lease.id, dialling: false }
      this.peers.set(id, p)
      if (this.nodeId < id) this.dial(id, p)
    }
  }
  legacyPeer(id: string): boolean {
    return this.peers.get(id)?.legacy === true
  }
  linked(id: string): boolean {
    return !this.stopped && !!this.lease() && !!this.peers.get(id)?.link
  }
  client(id: string): ReplicationClient {
    const p = this.peers.get(id)
    if (!p) throw new TransportError('The peer machine has no live session')
    p.client ??= new this.rpc.Client(p.endpoint, buildChannelCreds(this.options, id), {
      ...this.limits,
      'grpc.use_local_subchannel_pool': 1,
    })
    return p.client
  }
  private dial(id: string, p: MachinePeer): void {
    if (this.stopped || this.peers.get(id) !== p || p.dialling || p.link || p.legacy) return
    p.dialling = true
    const stream = this.client(id).replicate()
    const timer = setTimeout(() => stream.cancel(), this.helloTimeout)
    timer.unref()
    stream.once('data', (msg: ReplicationMessage) => {
      if (!msg.hello || msg.hello.nodeId !== id || this.peers.get(id) !== p) {
        stream.cancel()
        return
      }
      clearTimeout(timer)
      if (!msg.hello.multiplexing) {
        p.legacy = true
        stream.end()
        for (const group of this.groups.values()) this.legacy.dial(group, id)
      } else this.link(id, p, stream)
    })
    let finished = false
    const finish = () => {
      if (finished) return
      finished = true
      stream.cancel()
      clearTimeout(timer)
      p.dialling = false
      if (this.stopped || this.peers.get(id) !== p || p.legacy) return
      p.retry = setTimeout(() => this.dial(id, p), 250)
      p.retry.unref()
    }
    stream.once('end', finish)
    stream.once('status', finish)
    stream.once('error', finish)
    stream.once('close', finish)
    stream.write({ hello: this.hello() })
  }
  private accept(call: ServerDuplexStream<ReplicationMessage, ReplicationMessage>): void {
    const timer = setTimeout(() => call.end(), this.helloTimeout)
    timer.unref()
    call.on('error', () => {})
    call.once('close', () => clearTimeout(timer))
    call.once('data', (msg: ReplicationMessage) => {
      clearTimeout(timer)
      const hello = msg.hello
      if (!hello || !this.authenticates(call, hello.nodeId)) {
        call.end()
        return
      }
      if (!hello.multiplexing) {
        const group = this.groups.get(hello.groupId)
        if (!group || !group.member(hello.nodeId)) {
          call.end()
          return
        }
        const peer = this.peers.get(hello.nodeId)
        if (!peer || peer.link) {
          call.end()
          return
        }
        peer.legacy = true
        this.legacy.accept(group, hello.nodeId, call, hello)
        return
      }
      const p = this.peers.get(hello.nodeId)
      if (!p || hello.nodeId >= this.nodeId || p.link || p.legacy) {
        call.end()
        return
      }
      call.write({ hello: this.hello() })
      this.link(hello.nodeId, p, call)
    })
  }
  private link(id: string, p: MachinePeer, stream: Duplex<ReplicationMessage>): void {
    const link = new GroupScheduler(stream, this.queueBudget)
    p.link = link
    stream.on('data', (msg: ReplicationMessage) => {
      if (p.link !== link || this.peers.get(id) !== p) return
      try {
        const saving = this.receive(id, msg)
        if (saving) {
          stream.pause()
          void saving.then(
            () => stream.resume(),
            () => stream.end(),
          )
        }
      } catch {
        stream.end()
      }
    })
    const close = () => {
      if (p.link !== link || this.peers.get(id) !== p) return
      p.link = undefined
      link.close()
      for (const group of this.groups.values()) this.disconnectGroup(group, id)
    }
    stream.once('end', () => {
      close()
      stream.end()
    })
    stream.once('error', close)
    stream.once('close', close)
    for (const group of this.groups.values()) group.offer(id)
  }
  private receive(peer: string, msg: ReplicationMessage): Promise<void> | void {
    const compact = msg.compactPart ?? msg.compactCommit ?? msg.compactAck ?? msg.compactCancel
    const page = msg.pagePart ?? compact
    const frame = msg.groupOpen ?? msg.groupClose ?? msg.batch ?? msg.ack ?? page
    if (!frame) return
    const group = this.groups.get(frame.groupId)
    if (!group) {
      if (msg.groupOpen) {
        this.reject(peer, frame.groupId, msg.groupOpen.openId, 'TOPOLOGY_ERROR', 'The requested group is not attached')
        if (this.validateOpening(peer, msg.groupOpen)) this.activate?.(frame.groupId, peer)
      }
      return
    }
    if (
      page &&
      (frame !== page ||
        msg.hello ||
        (compact &&
          (msg.pagePart ||
            [msg.compactPart, msg.compactCommit, msg.compactAck, msg.compactCancel].filter(Boolean).length !== 1)))
    ) {
      group.forget(peer)
      return
    }
    if (msg.groupOpen) group.opened(peer, msg.groupOpen)
    else if (msg.groupClose) {
      if (group.offers.get(peer) === msg.groupClose.openId) {
        this.peers.get(peer)?.link?.cancel(group.group)
        group.forget(peer)
      }
    } else return group.receive(peer, msg)
  }
  send(peer: string, id: string, msg: ReplicationMessage): Promise<void> {
    const page = msg.pagePart ?? msg.compactPart ?? msg.compactCommit ?? msg.compactAck ?? msg.compactCancel
    if (this.legacyPeer(peer)) {
      if (page || msg.ack?.commitId) return Promise.reject(new TransportError('Pages require a shared stream'))
      return this.legacy.send(peer, id, msg)
    }
    const link = this.peers.get(peer)?.link
    if (!link) return Promise.reject(new TransportError('The peer stream is closed'))
    if ((msg.batch || msg.ack || page) && !this.groups.get(id)?.admitted(peer))
      return Promise.reject(new TransportError('The peer has not opened this group'))
    return link.send(id, msg)
  }
  reject(peer: string, id: string, openId: string, errorCode: string, message: string): void {
    if (this.legacyPeer(peer)) {
      this.legacy.drop(id, peer)
      return
    }
    this.peers.get(peer)?.link?.cancel(id)
    void this.send(peer, id, { groupClose: { groupId: id, openId, errorCode, message } }).catch(() => undefined)
  }
  attach(group: GroupTransport): void {
    this.groups.set(group.group, group)
    this.refreshGroup(group)
  }
  refreshGroup(group: GroupTransport): void {
    for (const [id, p] of this.peers)
      if (p.legacy) {
        if (!group.member(id)) this.legacy.drop(group.group, id)
        else if (this.nodeId < id) this.legacy.dial(group, id)
      } else if (p.link) {
        if (group.member(id)) group.offer(id)
        else if (group.remoteIds.has(id)) void group.refusePeer(id, new TransportError('The group membership changed'))
      }
  }
  async detach(group: GroupTransport): Promise<void> {
    if (this.groups.get(group.group) !== group) return
    this.groups.delete(group.group)
    for (const [id, peer] of this.peers) {
      this.legacy.drop(group.group, id)
      peer.link?.cancel(group.group)
    }
    for (const [id, openId] of group.remoteIds) {
      this.reject(id, group.group, openId, 'TOPOLOGY_ERROR', 'The database group closed')
      group.forget(id)
    }
    this.copies.closeGroup(group.group)
  }
  disconnectGroup(group: GroupTransport, id: string): void {
    group.cancelRetry(id)
    if (group.remoteIds.has(id)) this.peerLost?.(group.group, id)
    group.forget(id)
  }
  private drop(id: string, p: MachinePeer): void {
    clearTimeout(p.retry)
    p.link?.close()
    p.link?.stream.end()
    p.client?.close()
    for (const group of this.groups.values()) {
      this.disconnectGroup(group, id)
      this.legacy.drop(group.group, id)
    }
  }
  async stop(): Promise<void> {
    this.stopped = true
    for (const [id, p] of this.peers) this.drop(id, p)
    this.peers.clear()
    await shutdownGrpcServer(this.server)
  }
}
