import type { ServerDuplexStream } from '@grpc/grpc-js'
import { TransportError } from '../../replication/errors.js'
import { fromSyncAckPayload, fromSyncBatchPayload, fromSyncCompletePayload, fromSyncRequestPayload } from './codec.js'
import type { SyncMessage, SyncRequestPayload } from './generated/replication.js'
import { checkPageSize } from './group-message-size.js'
import type { Duplex } from './group-scheduler.js'
import type { GroupTransport } from './group-transport.js'
import { localHello } from './hello.js'
import type { NodeTransport } from './node-transport.js'
import { writeWithBackpressure } from './stream-util.js'

interface Copy {
  group: GroupTransport
  peer: string
  id: string
  stream: Duplex<SyncMessage>
  client: boolean
  ended: boolean
  persistent: boolean
  receiving: boolean
  timer: ReturnType<typeof setTimeout>
}

const COPY_IDLE_MS = 60_000

interface Waiting {
  group: GroupTransport
  peer: string
  start: () => void
  cancel: () => void
}

function key(group: string, peer: string, id: string) {
  return JSON.stringify([group, peer, id])
}

export class NodeCopies {
  private readonly copies = new Map<string, Copy>()
  private incoming = 0
  private readonly legacy = new Map<string, { group: GroupTransport; peer: string; stream: Duplex<SyncMessage> }>()
  private readonly waiting = new Map<string, Waiting>()
  private readonly rejoining = new Map<string, Waiting>()
  private readonly resumes = new Map<string, Waiting>()
  private readonly resuming = new Set<Copy>()
  constructor(
    private readonly host: NodeTransport,
    private readonly capacity: number,
  ) {}

  private full(resume: boolean) {
    return (resume ? this.resuming.size : this.copies.size - this.resuming.size) >= this.capacity
  }

  async request(group: GroupTransport, peer: string, request: SyncRequestPayload): Promise<void> {
    if (!group.admitted(peer)) throw new TransportError('Cannot copy a database from a closed group')
    const resume = request.commitId !== undefined
    if (this.full(resume)) {
      const waiting = resume ? this.resumes : group.pages?.history.current ? this.rejoining : this.waiting
      const id = key(group.group, peer, request.requestId)
      return new Promise<void>((resolve, reject) => {
        waiting.set(id, {
          group,
          peer,
          start: () => {
            waiting.delete(id)
            this.request(group, peer, request).then(resolve, reject)
          },
          cancel: () => {
            waiting.delete(id)
            reject(new TransportError('The group closed before its first sync started'))
          },
        })
      })
    }
    const existing = this.legacy.get(key(group.group, peer, ''))
    if (existing) {
      if (group.pages || request.commitId !== undefined || request.sequence !== undefined)
        throw new TransportError('Page replication requires a shared stream')
      this.register(group, peer, request.requestId, existing.stream, true, true)
      await writeWithBackpressure(existing.stream, { syncRequest: request })
      return
    }
    const stream = this.host.client(peer).sync()
    const copy = this.register(group, peer, request.requestId, stream, true)
    if (resume) this.resuming.add(copy)
    let welcomed = false
    stream.on('data', (msg: SyncMessage) => {
      if (!welcomed) {
        welcomed =
          !msg.pagePart &&
          msg.hello?.nodeId === peer &&
          msg.hello?.groupId === group.group &&
          (msg.hello.multiplexing === true || this.host.legacyPeer(peer)) &&
          (!group.localEncrypted || msg.hello.encrypted)
        if (!welcomed) this.close(copy)
        return
      }
      void this.receive(copy, msg).catch(() => this.close(copy))
    })
    await writeWithBackpressure(stream, { hello: { ...localHello(group), multiplexing: true } })
    await writeWithBackpressure(stream, { syncRequest: request })
  }

  accept(call: ServerDuplexStream<SyncMessage, SyncMessage>): void {
    if (this.incoming >= this.capacity + 1) {
      call.end()
      return
    }
    this.incoming++
    let reserved = true
    const release = () => {
      if (reserved) {
        reserved = false
        this.incoming--
      }
    }
    const timer = setTimeout(() => {
      release()
      call.end()
    }, this.host.helloTimeout)
    timer.unref()
    call.on('error', release)
    call.once('close', () => {
      clearTimeout(timer)
      release()
    })
    let group: GroupTransport | undefined
    let peer = ''
    let copy: Copy | undefined
    call.on('data', (msg: SyncMessage) => {
      if (!group) {
        const hello = msg.hello
        if (!hello || msg.pagePart || !this.host.authenticates(call, hello.nodeId)) {
          call.end()
          return
        }
        peer = hello.nodeId
        group = this.host.groups.get(hello.groupId)
        if (!group?.member(peer) || (group.localEncrypted && !hello.encrypted)) {
          call.end()
          return
        }
        if (!hello.multiplexing) {
          clearTimeout(timer)
          release()
          this.acceptLegacy(group, peer, call)
        }
        call.write({ hello: { ...localHello(group), multiplexing: !!hello.multiplexing } })
        return
      }
      if (this.legacy.get(key(group.group, peer, ''))?.stream === call) {
        void this.legacyFrame(group, peer, call, msg).catch(() => call.end())
        return
      }
      if (!copy) {
        const request = msg.syncRequest
        if (
          !group.admitted(peer) ||
          !request ||
          msg.pagePart ||
          (!group.pages && (request.commitId !== undefined || request.sequence !== undefined)) ||
          request.groupId !== group.group ||
          request.joinerNodeId !== peer ||
          !request.requestId ||
          request.requestId.length > 256 ||
          group.newerTerm(peer, request, 'sync-request')
        ) {
          call.end()
          return
        }
        clearTimeout(timer)
        release()
        const resume = request.commitId !== undefined
        if (this.full(resume) || this.copies.has(key(group.group, peer, request.requestId))) {
          call.write({
            syncAck: {
              requestId: request.requestId,
              joinerNodeId: peer,
              table: '__schema__',
              batchIndex: -1,
              success: false,
              error: 'Sync capacity reached, retry later',
              groupId: group.group,
              primaryTerm: request.primaryTerm,
            },
          })
          call.end()
          return
        }
        copy = this.register(group, peer, request.requestId, call, false)
        if (resume) this.resuming.add(copy)
        const current = copy
        void group.syncRequestHandler?.(fromSyncRequestPayload(request), peer).catch(() => this.close(current))
        return
      }
      void this.receive(copy, msg).catch(() => {
        if (copy) this.close(copy)
      })
    })
    call.on('end', () => {
      release()
      call.end()
    })
  }

  private acceptLegacy(group: GroupTransport, peer: string, stream: Duplex<SyncMessage>): void {
    const id = key(group.group, peer, '')
    this.legacy.get(id)?.stream.end()
    this.legacy.set(id, { group, peer, stream })
    const clear = () => {
      if (this.legacy.get(id)?.stream === stream) this.legacy.delete(id)
      for (const copy of this.copies.values()) if (copy.stream === stream) this.close(copy)
    }
    stream.once('close', clear)
    stream.once('end', clear)
    stream.once('error', clear)
  }

  private async legacyFrame(
    group: GroupTransport,
    peer: string,
    stream: Duplex<SyncMessage>,
    msg: SyncMessage,
  ): Promise<void> {
    const frame = msg.syncRequest ?? msg.syncBatch ?? msg.syncAck ?? msg.syncComplete
    if (
      group.pages ||
      msg.pagePart ||
      msg.syncRequest?.commitId !== undefined ||
      msg.syncRequest?.sequence !== undefined ||
      !group.admitted(peer) ||
      !frame ||
      frame.groupId !== group.group ||
      !frame.requestId ||
      frame.requestId.length > 256
    ) {
      stream.end()
      return
    }
    const copy = this.copies.get(key(group.group, peer, frame.requestId))
    if (msg.syncRequest) {
      if (copy || msg.syncRequest.joinerNodeId !== peer || this.full(false)) {
        stream.write({
          syncAck: {
            requestId: frame.requestId,
            joinerNodeId: peer,
            table: '__schema__',
            batchIndex: -1,
            success: false,
            error: 'Sync capacity reached or duplicate request',
            groupId: group.group,
            primaryTerm: frame.primaryTerm,
          },
        })
        return
      }
      this.register(group, peer, frame.requestId, stream, false, true)
      await group.syncRequestHandler?.(fromSyncRequestPayload(msg.syncRequest), peer)
    } else if (copy) await this.receive(copy, msg)
  }

  private register(
    group: GroupTransport,
    peer: string,
    id: string,
    stream: Duplex<SyncMessage>,
    client: boolean,
    persistent = false,
  ): Copy {
    const timer = setTimeout(() => this.close(copy), COPY_IDLE_MS)
    timer.unref()
    const copy = { group, peer, id, stream, client, timer, ended: false, persistent, receiving: false }
    this.copies.set(key(group.group, peer, id), copy)
    if (persistent) return copy
    stream.on('error', () => this.close(copy))
    stream.once('close', () => this.close(copy))
    stream.once('end', () => this.close(copy))
    stream.once('status', () => this.close(copy))
    return copy
  }
  private async receive(copy: Copy, msg: SyncMessage): Promise<void> {
    if (copy.ended) return
    const { group, peer, id } = copy
    const frame = msg.syncAck ?? msg.syncBatch ?? msg.syncComplete ?? msg.pagePart
    if (!group.admitted(peer) || !frame || frame.groupId !== group.group || frame.requestId !== id) {
      this.close(copy)
      return
    }
    if (group.newerTerm(peer, frame, copy.client ? 'sync-data' : 'ack')) return this.close(copy)
    copy.timer.refresh()
    if (copy.receiving) {
      this.close(copy)
      return
    }
    if (msg.pagePart) {
      if (!copy.client || !group.pages || copy.persistent || msg.hello || msg.syncRequest || frame !== msg.pagePart)
        return this.close(copy)
      checkPageSize(msg, group.sizeLimit)
      copy.receiving = true
      copy.stream.pause()
      try {
        await group.pages.copies.receive(peer, msg.pagePart)
      } finally {
        copy.receiving = false
      }
      if (!copy.ended) copy.stream.resume()
    } else if (copy.client && msg.syncBatch && !group.pages?.active()) {
      copy.receiving = true
      try {
        await group.syncBatchHandler?.(fromSyncBatchPayload(msg.syncBatch), peer)
      } finally {
        copy.receiving = false
      }
    } else if (copy.client && msg.syncComplete) {
      if (!group.pages && msg.syncComplete.commitId !== undefined) return this.close(copy)
      copy.ended = true
      try {
        await group.syncCompleteHandler?.(fromSyncCompletePayload(msg.syncComplete), peer)
      } finally {
        this.close(copy)
      }
    } else if (msg.syncAck && (!copy.client || !msg.syncAck.success)) {
      if (!group.pages && msg.syncAck.partIndex !== undefined) return this.close(copy)
      group.syncAckHandler?.(fromSyncAckPayload(msg.syncAck), peer)
      if (!msg.syncAck.success) this.close(copy)
    } else this.close(copy)
  }
  async send(group: GroupTransport, peer: string, id: string, msg: SyncMessage): Promise<void> {
    const copy = this.copies.get(key(group.group, peer, id))
    if (!copy || !group.admitted(peer)) throw new TransportError('The first-sync stream has closed')
    copy.timer.refresh()
    await writeWithBackpressure(copy.stream, msg)
    if (msg.syncComplete || msg.syncAck?.success === false) this.close(copy)
  }
  private close(copy: Copy): void {
    const id = key(copy.group.group, copy.peer, copy.id)
    if (this.copies.get(id) !== copy) return
    this.copies.delete(id)
    const resume = this.resuming.delete(copy)
    clearTimeout(copy.timer)
    const interrupted = copy.client && !copy.ended
    copy.ended = true
    copy.group.pages?.copies.close(copy.peer, copy.id, interrupted)
    if (!copy.persistent) copy.stream.end()
    if (interrupted)
      copy.group.syncAckHandler?.(
        {
          requestId: copy.id,
          joinerNodeId: copy.group.localNodeId,
          groupId: copy.group.group,
          primaryTerm: copy.group.localPrimaryTerm,
          table: '__schema__',
          batchIndex: -1,
          success: false,
          error: 'The first-sync stream closed',
        },
        copy.peer,
      )
    const pending = resume
      ? this.resumes.values().next().value
      : (this.rejoining.values().next().value ?? this.waiting.values().next().value)
    pending?.start()
  }
  closeGroup(group: string, peer?: string): void {
    for (const [id, channel] of this.legacy) {
      if (channel.group.group === group && (!peer || channel.peer === peer)) {
        this.legacy.delete(id)
        channel.stream.end()
      }
    }
    for (const waiting of [this.waiting, this.rejoining, this.resumes])
      for (const pending of waiting.values())
        if (pending.group.group === group && (!peer || pending.peer === peer)) pending.cancel()
    for (const copy of this.copies.values())
      if (copy.group.group === group && (!peer || copy.peer === peer)) this.close(copy)
  }
}
