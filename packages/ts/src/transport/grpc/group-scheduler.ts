import type { ClientDuplexStream, ServerDuplexStream } from '@grpc/grpc-js'
import { TransportError } from '../../replication/errors.js'
import { ReplicationMessage } from './generated/replication.js'
import { writeWithBackpressure } from './stream-util.js'

export type Duplex<Message> = ClientDuplexStream<Message, Message> | ServerDuplexStream<Message, Message>
interface Entry {
  bytes: number
  message: ReplicationMessage
  group: string
  scope?: { valid: boolean; waiting: number }
  resolve: () => void
  reject: (reason: Error) => void
}

export class GroupScheduler {
  private readonly data = new Map<string, Entry[]>()
  private readonly controls: Entry[] = []
  private head = 0
  private readonly controlGroups = new Map<string, { valid: boolean; waiting: number }>()
  private writing = false
  private closed = false
  constructor(
    readonly stream: Duplex<ReplicationMessage>,
    private readonly budget: { available: number },
  ) {}
  send(group: string, message: ReplicationMessage): Promise<void> {
    if (this.closed) return Promise.reject(new TransportError('The replication stream is closed'))
    return new Promise((resolve, reject) => {
      const bytes = message.batch && this.writing ? ReplicationMessage.encode(message).finish().byteLength : 0
      if (bytes > this.budget.available) {
        reject(new TransportError('The node has no space for another queued replication batch'))
        return
      }
      this.budget.available -= bytes
      const entry: Entry = { message, resolve, reject, group, bytes }
      if (!message.batch) {
        const scope = this.controlGroups.get(group) ?? { valid: true, waiting: 0 }
        if (!scope.waiting) this.controlGroups.set(group, scope)
        scope.waiting++
        entry.scope = scope
        this.controls.push(entry)
      } else {
        const queue = this.data.get(group)
        if (queue) queue.push(entry)
        else this.data.set(group, [entry])
      }
      if (!this.writing) void this.flush()
    })
  }
  private next(): Entry | undefined {
    while (this.head < this.controls.length) {
      const control = this.controls[this.head++]
      if (this.head === this.controls.length || (this.head >= 1024 && this.head * 2 >= this.controls.length)) {
        this.controls.splice(0, this.head)
        this.head = 0
      }
      const scope = control.scope
      if (scope) {
        scope.waiting--
        if (!scope.waiting && this.controlGroups.get(control.group) === scope) this.controlGroups.delete(control.group)
        if (scope.valid) return control
      }
      control.reject(new TransportError('The replication group closed'))
    }
    for (const [id, queue] of this.data) {
      const entry = queue.shift()
      if (entry) this.budget.available += entry.bytes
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
    const scope = this.controlGroups.get(group)
    if (scope) {
      scope.valid = false
      this.controlGroups.delete(group)
    }
    for (const entry of this.data.get(group) ?? []) {
      this.budget.available += entry.bytes
      entry.reject(new TransportError('The replication group closed'))
    }
    this.data.delete(group)
  }
  close(): void {
    this.closed = true
    for (const group of this.data.keys()) this.cancel(group)
    this.controlGroups.clear()
    for (const entry of this.controls.splice(this.head))
      entry.reject(new TransportError('The replication stream closed'))
  }
}
