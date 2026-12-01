import type { ClientDuplexStream, ServerDuplexStream } from '@grpc/grpc-js'
import { TransportError } from '../../replication/errors.js'
import type { ReplicationMessage } from './generated/replication.js'
import { writeWithBackpressure } from './stream-util.js'

export type Duplex<Message> = ClientDuplexStream<Message, Message> | ServerDuplexStream<Message, Message>
interface Entry {
  message: ReplicationMessage
  resolve: () => void
  reject: (reason: Error) => void
}

/** Shares one peer stream among groups and sends control messages first. @internal */
export class GroupScheduler {
  private readonly data = new Map<string, Entry[]>()
  private readonly controls: Entry[] = []
  private writing = false
  private closed = false
  constructor(readonly stream: Duplex<ReplicationMessage>) {}
  send(group: string, message: ReplicationMessage): Promise<void> {
    if (this.closed) return Promise.reject(new TransportError('The replication stream is closed'))
    return new Promise((resolve, reject) => {
      const entry = { message, resolve, reject }
      if (!message.batch) this.controls.push(entry)
      else {
        const queue = this.data.get(group)
        if (queue) queue.push(entry)
        else this.data.set(group, [entry])
      }
      if (!this.writing) void this.flush()
    })
  }
  private next(): Entry | undefined {
    const control = this.controls.shift()
    if (control) return control
    for (const [id, queue] of this.data) {
      const entry = queue.shift()
      this.data.delete(id)
      if (queue.length) this.data.set(id, queue)
      return entry
    }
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
    for (const entry of this.data.get(group) ?? []) entry.reject(new TransportError('The replication group closed'))
    this.data.delete(group)
  }
  close(): void {
    this.closed = true
    for (const group of this.data.keys()) this.cancel(group)
    for (const entry of this.controls.splice(0)) entry.reject(new TransportError('The replication stream closed'))
  }
}
