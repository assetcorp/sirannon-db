import type { PagePart } from '../../transport/grpc/generated/replication.js'
import { ReplicationError } from '../errors.js'
import type { SyncAck } from '../types.js'
import type { PageGroup } from './group.js'

export class SnapshotWindow {
  private sent = 0n
  private received = 0n
  private failure?: Error
  private timer?: ReturnType<typeof setTimeout>
  private wake?: () => void

  constructor(
    readonly id: string,
    private readonly peer: string,
    private readonly group: PageGroup,
    private readonly limit: number,
  ) {}

  get interruptedBurst() {
    return this.received < this.limit && this.sent - this.received > 1n
  }

  close(error = new ReplicationError('The snapshot stream closed')) {
    this.failure ??= error
    clearTimeout(this.timer)
    this.wake?.()
  }

  acknowledge(ack: SyncAck) {
    if (
      !ack.success ||
      ack.partIndex !== this.received ||
      this.received === this.sent ||
      ack.table !== '' ||
      ack.batchIndex !== 0
    )
      return this.close(new ReplicationError('The replica refused a snapshot part'))
    this.received++
    if (this.received === this.sent) clearTimeout(this.timer)
    else this.timer?.refresh()
    this.wake?.()
  }

  async send(part: PagePart) {
    if (this.failure) throw this.failure
    if (this.sent === this.received) {
      this.timer = setTimeout(
        () => this.close(new ReplicationError('The snapshot timed out')),
        this.group.engine.syncAckTimeoutMs,
      )
    }
    this.sent++
    await this.group.transport.sendPage(this.peer, part)
    const limit = part.last ? 1 : this.limit
    while (!this.failure && this.sent - this.received >= limit) {
      await new Promise<void>(resolve => {
        this.wake = resolve
      })
      this.wake = undefined
    }
    if (this.failure) throw this.failure
  }
}
