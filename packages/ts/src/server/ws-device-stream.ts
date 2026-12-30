import { TransactionGrouper } from '../core/cdc/transaction-grouper.js'
import type { ChangeEvent } from '../core/types.js'
import type { FrameAppendOutcome } from './ws-device-frames.js'
import { DeviceSocketWatch } from './ws-device-socket-watch.js'
import type { DeviceStreamDeps } from './ws-device-stream-deps.js'
import { DeviceWindow } from './ws-device-window.js'

export const DEFAULT_MAX_UNACKNOWLEDGED_CHANGES = 1_000

const MAX_CATCHUP_READ_BATCH = 1_000
const MIN_CATCHUP_READ_BATCH = 32

/**
 * Streams the change log to one device subscription with bounded memory.
 *
 * In `live` mode, the poller passes each event through a one-event lookahead
 * that sets the `txEnd` flag, so the stream holds back at most one event. When
 * the stream cannot send, because the delivery window is full or uWebSockets
 * reports backpressure on the socket, it switches to `catchup` mode. In that mode it buffers
 * no events and records the position where it stopped, then reads the missing
 * range from the change log once the device acknowledges more changes or the
 * socket drains. The stream keeps no separate buffer, because the server
 * keeps every change that a live device has not acknowledged in the change log.
 */
export class DeviceChangeStream {
  private storedCursor: bigint | null
  private mode: 'live' | 'catchup'
  private grouper: TransactionGrouper | null = null
  private catchupFrom: bigint
  private window: DeviceWindow
  private processedSeq: bigint
  private heldSeq: bigint | null = null
  private lastQueuedTxId: string | undefined
  private midTransaction = false
  private draining = false
  private wakeRequested = false
  private socketWait = false
  private halted = false
  private liveFloorSeq: bigint
  private catchupBatch = MAX_CATCHUP_READ_BATCH
  private readonly socketWatch: DeviceSocketWatch

  constructor(
    private readonly deps: DeviceStreamDeps,
    baselineSeq: bigint,
    startMode: 'live' | 'catchup',
  ) {
    this.storedCursor = deps.storedCursor
    this.mode = startMode
    this.catchupFrom = baselineSeq
    this.processedSeq = baselineSeq
    this.window = new DeviceWindow(baselineSeq, deps.maxUnacknowledgedChanges, deps.logGaps)
    this.liveFloorSeq = baselineSeq
    this.socketWatch = new DeviceSocketWatch(
      { buffered: deps.socketBuffered, congested: deps.socketCongested, flush: deps.flushSocket },
      deps.socketCheckIntervalMs,
      () => this.checkSocket(),
    )
  }

  get deviceId(): string {
    return this.deps.deviceId
  }

  get stopped(): boolean {
    return this.halted
  }

  get holdsCursor(): boolean {
    return this.storedCursor !== null
  }

  get catchingUp(): boolean {
    return this.mode === 'catchup'
  }

  /**
   * The highest sequence that pruning can delete without taking a change that this stream has yet to send, or `null`
   * when the stream needs nothing kept. A stream at or past the device's stored cursor needs nothing here, because the
   * change log keeps every change above that cursor, up to the limits that the server's settings place on it. A device
   * that went back to an earlier copy of its data resumes below its cursor, so the stream keeps the changes between.
   */
  get logBound(): bigint | null {
    const bound = this.halted ? null : this.unsentAfter()
    return bound !== null && this.storedCursor !== null && this.storedCursor <= bound ? null : bound
  }

  private unsentAfter(): bigint | null {
    if (this.mode === 'catchup') return this.resumePosition()
    const pendingSeq = this.grouper?.pendingSeq ?? null
    return pendingSeq === null ? null : pendingSeq - 1n
  }

  start(): void {
    if (this.mode === 'catchup') {
      this.requestDrain()
    }
  }

  receiveLive(event: ChangeEvent): void {
    if (this.halted || this.mode !== 'live' || event.seq <= this.liveFloorSeq) return
    this.ensureGrouper().receive(event)
  }

  onBatchEnd(atTxBoundary: boolean): void {
    if (this.halted || this.mode !== 'live') return
    if (this.grouper !== null && !this.grouper.flush(atTxBoundary)) return
    this.settleFrame(this.deps.packer?.flush() ?? 'queued')
  }

  onAck(seq: bigint): void {
    if (this.storedCursor === null || seq > this.storedCursor) this.storedCursor = seq
    if (this.halted) return
    this.window.acknowledged(seq)
    if (this.mode === 'catchup') {
      this.requestDrain()
    }
  }

  onSocketDrain(): void {
    if (this.halted) return
    this.socketWait = false
    if (this.mode === 'catchup') {
      this.requestDrain()
    }
  }

  stop(): void {
    this.halted = true
    this.grouper = null
    this.deps.packer?.clear()
    this.socketWatch.stop()
  }

  /** Streams only the changes after `seq` from here on, and discards every change that the stream has yet to send. */
  restartAfter(seq: bigint): void {
    this.deps.packer?.clear()
    this.grouper = null
    this.heldSeq = null
    this.lastQueuedTxId = undefined
    this.midTransaction = false
    this.catchupFrom = this.processedSeq = this.liveFloorSeq = seq
    this.window = new DeviceWindow(seq, this.deps.maxUnacknowledgedChanges, this.deps.logGaps)
    this.mode = 'live'
    this.halted = false
  }

  /** Starts checking the socket on a timer while it holds unsent bytes, after the server wrote another frame to it. */
  watchSocket(): void {
    if (this.halted || this.deps.socketBuffered() === 0) return
    this.socketWatch.arm()
  }

  private checkSocket(): boolean {
    if (this.halted) return false
    if (this.socketWait && !this.deps.socketCongested()) this.onSocketDrain()
    return this.socketWait
  }

  private ensureGrouper(): TransactionGrouper {
    this.grouper ??= new TransactionGrouper(event => this.deliver(event))
    return this.grouper
  }

  private deliver(event: ChangeEvent): boolean {
    if (this.halted) return false

    const startsTransaction = event.txId === undefined || event.txId !== this.lastQueuedTxId
    if (this.window.closed && (this.deps.pacing === 'perEvent' || startsTransaction)) {
      this.enterCatchup()
      return false
    }

    const outcome: FrameAppendOutcome =
      this.deps.packer === null ? this.deps.sendEvent(event) : this.deps.packer.append(event)
    if (outcome === 'dropped') {
      this.stop()
      this.deps.onOverload()
      return false
    }

    this.lastQueuedTxId = event.txId
    this.window.queued(event.seq)
    if (event.seq > this.processedSeq) {
      this.processedSeq = event.seq
    }
    this.midTransaction = event.txEnd !== true && event.txId !== undefined

    if (outcome === 'buffered') {
      this.parkOnSocket()
      this.enterCatchup()
      return false
    }
    return true
  }

  /**
   * Makes the stream wait for a drain event only while the socket is congested.
   * uWebSockets reports `buffered` for any send that it cannot finish at once,
   * including one that leaves only a few hundred bytes of a frame queued, and
   * it fires a drain event only when the socket becomes writable again. If the
   * stream waited on every `buffered` outcome, it could wait on a small
   * remainder for a drain event that never fires.
   */
  private parkOnSocket(): void {
    this.socketWait = this.deps.socketCongested()
    this.socketWatch.arm()
  }

  /**
   * Discards the in-flight stream state and switches to reading the change log.
   * The event that the grouper holds back is still unqueued, and its seq is
   * above both watermarks, so discarding it loses no change. The catch-up read
   * starts after the later of two positions. `highestQueuedSeq` is the last
   * event that the stream queued on the socket, and `processedSeq` can be further
   * ahead when the transform suppresses every event after that one, so the
   * stream skips a long sequence of echoes of the device's writes on every pause.
   */
  private enterCatchup(): void {
    const flushed = this.deps.packer?.flush() ?? 'queued'
    if (flushed === 'dropped') {
      this.stop()
      this.deps.onOverload()
      return
    }
    if (flushed === 'buffered') {
      this.parkOnSocket()
    }
    this.mode = 'catchup'
    this.grouper = null
    this.heldSeq = null
    this.catchupFrom = this.resumePosition()
    if (!this.socketWait) {
      this.requestDrain()
    }
  }

  private resumePosition(): bigint {
    const { highestQueuedSeq } = this.window
    return this.processedSeq > highestQueuedSeq ? this.processedSeq : highestQueuedSeq
  }

  /**
   * Starts the catch-up read, or sets a flag for another read when one is
   * already in progress. Without the flag, a read that stops partway because
   * of backpressure that clears before the read ends could leave the stream in
   * catch-up mode with no read scheduled to resume it.
   */
  private requestDrain(): void {
    if (this.draining) {
      this.wakeRequested = true
      return
    }
    void this.drain()
  }

  /**
   * Returns true when the catch-up read must pause for a full delivery window,
   * which happens at any event under `perEvent` pacing and only at a
   * transaction boundary under `perTransaction` pacing. A `perTransaction`
   * device acknowledges only whole transactions that it has applied, so if
   * the stream held back the rest of an open transaction, it would wait for
   * an acknowledgement that the device never sends.
   */
  private readGateClosed(): boolean {
    if (!this.window.closed) return false
    return this.deps.pacing === 'perEvent' || !this.midTransaction
  }

  /**
   * Sets the size of the next catch-up read to twice the number of events that
   * the stream offered from the last read, between 32 and 1,000. When a read stops
   * at a full socket, the stream discards every event after the one where it
   * stopped, so with a larger fixed batch the server would decode the same rows again on
   * every pause for a device on a congested link. Doubling the count gives a
   * caught-up device full batches and a paced device batches close to the
   * number of events that its socket accepts.
   */
  private resizeCatchupBatch(accepted: number): void {
    const doubled = accepted * 2
    if (doubled < MIN_CATCHUP_READ_BATCH) {
      this.catchupBatch = MIN_CATCHUP_READ_BATCH
      return
    }
    this.catchupBatch = doubled > MAX_CATCHUP_READ_BATCH ? MAX_CATCHUP_READ_BATCH : doubled
  }

  private async drain(): Promise<void> {
    if (this.draining || this.halted) return
    this.draining = true
    try {
      while (!this.halted && this.mode === 'catchup') {
        this.wakeRequested = false
        if (this.socketWait) return
        if (this.readGateClosed()) {
          this.settleFrame(this.deps.packer?.flush() ?? 'queued')
          return
        }

        const upTo = this.deps.logCursor()
        if (this.catchupFrom >= upTo) {
          this.goLive()
          return
        }

        let events: ChangeEvent[]
        try {
          events = await this.deps.readLog(this.catchupFrom, upTo, this.catchupBatch)
        } catch (err) {
          if (this.halted) return
          this.halted = true
          this.deps.onFault(err)
          return
        }
        if (this.halted || this.mode !== 'catchup') return

        if (events.length === 0) {
          this.catchupFrom = upTo
          this.goLive()
          return
        }

        const grouper = this.ensureGrouper()
        let offered = 0
        let stopped = false
        for (const event of events) {
          this.catchupFrom = event.seq
          offered += 1
          const delivered = this.deps.transform(event)
          if (delivered === null) {
            if (this.heldSeq === null && event.seq > this.processedSeq) {
              this.processedSeq = event.seq
            }
            continue
          }
          if (!grouper.receive(delivered)) {
            this.resizeCatchupBatch(offered)
            stopped = true
            break
          }
          const settledBefore = event.seq - 1n
          if (settledBefore > this.processedSeq) {
            this.processedSeq = settledBefore
          }
          this.heldSeq = delivered.txId === undefined ? null : event.seq
        }
        if (!stopped) {
          this.resizeCatchupBatch(this.catchupBatch)
        }
      }
    } finally {
      this.draining = false
      if (this.wakeRequested) {
        this.wakeRequested = false
        void this.drain()
      }
    }
  }

  /**
   * Switches the stream back to the live feed. This method is synchronous and
   * follows a log read directly, so that no poller tick can dispatch events
   * between the caught-up check and the switch to `live` mode. The stream keeps its grouper across the switch,
   * and when the poller's last batch ends at a transaction boundary, the
   * boundary flush releases the event that the grouper holds, as it does for
   * an ordinary subscription that resumes.
   */
  private goLive(): void {
    this.mode = 'live'
    this.liveFloorSeq = this.catchupFrom
    const grouper = this.ensureGrouper()
    const atBoundary = this.deps.logCursorAtTxBoundary()
    if (!grouper.flush(atBoundary)) return
    if (atBoundary) {
      this.heldSeq = null
    }
    this.settleFrame(this.deps.packer?.flush() ?? 'queued')
  }

  private settleFrame(outcome: FrameAppendOutcome): void {
    if (this.halted) return
    if (outcome === 'dropped') {
      this.stop()
      this.deps.onOverload()
      return
    }
    if (outcome === 'buffered') {
      this.parkOnSocket()
      if (this.mode === 'live') {
        this.enterCatchup()
      }
    }
  }
}
