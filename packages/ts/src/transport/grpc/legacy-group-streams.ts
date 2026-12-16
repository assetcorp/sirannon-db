import { randomUUID } from 'node:crypto'
import { TransportError } from '../../replication/errors.js'
import type { Hello, ReplicationMessage } from './generated/replication.js'
import { type Duplex, GroupScheduler } from './group-scheduler.js'
import type { GroupTransport } from './group-transport.js'
import { localHello } from './hello.js'
import type { NodeTransport } from './node-transport.js'

interface Link {
  group: GroupTransport
  peer: string
  stream: Duplex<ReplicationMessage>
  scheduler: GroupScheduler
  connected: boolean
}

export class LegacyGroupStreams {
  private readonly links = new Map<string, Link>()
  private readonly retries = new Map<string, ReturnType<typeof setTimeout>>()
  constructor(private readonly host: NodeTransport) {}
  private key(group: string, peer: string) {
    return JSON.stringify([group, peer])
  }

  dial(group: GroupTransport, peer: string): void {
    const key = this.key(group.group, peer)
    if (
      !this.host.legacyPeer(peer) ||
      !group.connected ||
      !group.member(peer) ||
      this.links.has(key) ||
      this.retries.has(key)
    )
      return
    const stream = this.host.client(peer).replicate()
    const link = this.bind(group, peer, stream)
    const timeout = setTimeout(() => stream.cancel(), this.host.helloTimeout)
    timeout.unref()
    stream.once('close', () => clearTimeout(timeout))
    stream.once('data', (msg: ReplicationMessage) => {
      clearTimeout(timeout)
      if (!msg.hello || !this.welcome(link, msg.hello)) stream.cancel()
    })
    stream.write({ hello: localHello(group) })
  }

  accept(group: GroupTransport, peer: string, stream: Duplex<ReplicationMessage>, hello: Hello): void {
    const key = this.key(group.group, peer)
    const previous = this.links.get(key)
    if (previous) this.close(previous, false)
    const timer = this.retries.get(key)
    clearTimeout(timer)
    this.retries.delete(key)
    const link = this.bind(group, peer, stream)
    stream.write({ hello: localHello(group) })
    if (!this.welcome(link, hello)) this.close(link, false)
  }

  private welcome(link: Link, hello: Hello): boolean {
    const { group, peer } = link
    const lease = this.host.peerLease(peer)
    if (!lease || hello.nodeId !== peer || hello.groupId !== group.group || hello.multiplexing) return false
    group.opened(peer, { ...hello, openId: lease + '/' + randomUUID() }, false)
    link.connected = group.admitted(peer)
    return link.connected
  }

  private bind(group: GroupTransport, peer: string, stream: Duplex<ReplicationMessage>): Link {
    const key = this.key(group.group, peer)
    const link = { group, peer, stream, scheduler: new GroupScheduler(stream, this.host.queueBudget), connected: false }
    this.links.set(key, link)
    stream.on('data', (msg: ReplicationMessage) => {
      if (!link.connected || this.links.get(key) !== link) return
      if ((msg.batch ?? msg.ack)?.groupId !== group.group) {
        this.close(link, true)
        return
      }
      group.receive(peer, msg)
    })
    const close = () => this.close(link, true)
    stream.once('end', close)
    stream.once('error', close)
    stream.once('close', close)
    return link
  }

  send(peer: string, id: string, msg: ReplicationMessage): Promise<void> {
    const link = this.links.get(this.key(id, peer))
    if (!link?.connected || !link.group.admitted(peer))
      return Promise.reject(new TransportError('The group stream is closed'))
    return link.scheduler.send(id, msg)
  }

  private close(link: Link, reconnect: boolean): void {
    const { group, peer } = link
    const key = this.key(group.group, peer)
    if (this.links.get(key) !== link) return
    this.links.delete(key)
    link.scheduler.close()
    link.stream.end()
    if (reconnect && link.connected) this.host.disconnectGroup(group, peer)
    else group.forget(peer)
    if (reconnect && this.host.legacyPeer(peer) && group.connected && group.member(peer) && this.host.nodeId < peer) {
      const timer = setTimeout(() => {
        this.retries.delete(key)
        this.dial(group, peer)
      }, 1000)
      timer.unref()
      this.retries.set(key, timer)
    }
  }

  drop(group: string, peer: string): void {
    const key = this.key(group, peer)
    clearTimeout(this.retries.get(key))
    this.retries.delete(key)
    const link = this.links.get(key)
    if (link) this.close(link, false)
  }
}
