import { setTimeout as delay } from 'node:timers/promises'
import type { PagePart } from '../../transport/grpc/generated/replication.js'
import { ReplicationError } from '../errors.js'
import type { SyncAck } from '../types.js'
import type { PageGroup } from './group.js'

const MILLISECONDS_PER_SECOND = 1000

export class SnapshotWindow {
  private sent = 0n
  private received = 0n
  private failure?: Error
  private timer?: ReturnType<typeof setTimeout>
  private wake?: () => void
  private bytes = 0
  private started?: number

  constructor(
    readonly id: string,
    private readonly peer: string,
    private readonly group: PageGroup,
    private readonly limit: number,
    private readonly compact = false,
    private readonly bytesPerSecond?: number,
  ) {}

  private async pace(size: number) {
    if (this.bytesPerSecond === undefined) return
    const now = performance.now()
    this.started ??= now
    const due = this.started + (this.bytes * MILLISECONDS_PER_SECOND) / this.bytesPerSecond
    this.bytes += size
    if (due > now) await delay(due - now)
  }

  get interruptedBurst() {
    return this.received < this.limit && this.sent - this.received > 1n
  }

  close(error = new ReplicationError('The snapshot stream closed')) {
    this.failure ??= error
    clearTimeout(this.timer)
    this.wake?.()
    if (this.compact) this.group.engine.peerTracker.recheckWaiters()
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
    const { engine, history } = this.group
    const through = this.compact && history.peers.get(this.peer)?.pending[this.limit - 1]
    if (through) {
      await engine.peerTracker.waitUntil(
        () => !!this.failure || history.holds(this.peer, through.order),
        engine.ackTimeoutMs,
        'The replica did not confirm the writes ahead of the compacted file',
      )
      if (this.failure) throw this.failure
    }
    await this.pace(part.data.byteLength)
    if (this.failure) throw this.failure
    const verify = this.compact && part.last
    if (verify) clearTimeout(this.timer)
    if (this.sent === this.received || verify) {
      this.timer = setTimeout(
        () => this.close(new ReplicationError('The snapshot timed out')),
        verify ? this.group.engine.maxSyncDurationMs : this.group.engine.syncAckTimeoutMs,
      )
    }
    this.sent++
    if (this.compact) await this.group.transport.sendCompact(this.peer, { compactPart: part })
    else await this.group.transport.sendPage(this.peer, part)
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
