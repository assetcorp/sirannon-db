import type { ClientDuplexStream, ServerDuplexStream } from '@grpc/grpc-js'
import { TransportError } from '../../replication/errors.js'
import type { ReplicationMessage } from './generated/replication.js'
import { queueMessage } from './group-message-size.js'
import { writeWithBackpressure } from './stream-util.js'

export type Duplex<Message> = ClientDuplexStream<Message, Message> | ServerDuplexStream<Message, Message>
interface Entry {
  bytes: number
  channel: 'data' | 'control'
  message: ReplicationMessage
  resolve: () => void
  reject: (reason: Error) => void
}

const MINIMUM_ENTRY_BYTES = 512

export class GroupScheduler {
  private readonly groups = new Map<string, Entry[]>()
  private ready = this.groups.entries()
  private writing = false
  private closed = false
  constructor(
    readonly stream: Duplex<ReplicationMessage>,
    private readonly budget: { data: number; control: number },
  ) {}
  send(group: string, message: ReplicationMessage): Promise<void> {
    if (this.closed) return Promise.reject(new TransportError('The replication stream is closed'))
    return new Promise((resolve, reject) => {
      const channel =
        message.batch || message.pagePart || message.compactPart || message.compactCommit ? 'data' : 'control'
      const bytes = this.writing ? Math.max(MINIMUM_ENTRY_BYTES, queueMessage(message)) : 0
      if (bytes > this.budget[channel]) {
        reject(new TransportError('The node has no space for another queued replication message'))
        if (message.groupOpen || message.groupClose) {
          this.close()
          if ('cancel' in this.stream) this.stream.cancel()
          else this.stream.end()
        }
        return
      }
      this.budget[channel] -= bytes
      const entry: Entry = { message, resolve, reject, channel, bytes }
      const queue = this.groups.get(group)
      if (queue) queue.push(entry)
      else this.groups.set(group, [entry])
      if (!this.writing) void this.flush()
    })
  }
  private next(): Entry | undefined {
    if (!this.groups.size) {
      this.ready = this.groups.entries()
      return
    }
    const next = this.ready.next()
    if (next.done) return
    const [group, queue] = next.value
    this.groups.delete(group)
    const entry = queue.shift()
    if (queue.length) this.groups.set(group, queue)
    if (entry) this.budget[entry.channel] += entry.bytes
    return entry
  }
  private async flush(): Promise<void> {
    this.writing = true
    for (let entry = this.next(); entry; entry = this.next()) {
      try {
        await writeWithBackpressure(this.stream, entry.message)
        entry.resolve()
      } catch (error) {
        entry.reject(error instanceof Error ? error : new TransportError(String(error)))
        this.close()
        break
      }
    }
    this.writing = false
  }
  cancel(group: string): void {
    for (const entry of this.groups.get(group) ?? []) {
      this.budget[entry.channel] += entry.bytes
      entry.reject(new TransportError('The replication group closed'))
    }
    this.groups.delete(group)
  }
  close(): void {
    this.closed = true
    for (const group of this.groups.keys()) this.cancel(group)
    this.ready = this.groups.entries()
  }
}
