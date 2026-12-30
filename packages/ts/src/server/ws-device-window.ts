import { SKIPPED_SEQUENCES_PER_TERM } from '../core/cdc/change-log-gaps.js'

export class DeviceWindow {
  private readonly skips: { after: bigint; before: bigint }[] = []
  private highest: bigint
  private acked: bigint

  constructor(
    baselineSeq: bigint,
    private readonly maxUnacknowledgedChanges: number,
  ) {
    this.highest = baselineSeq
    this.acked = baselineSeq
  }

  get highestQueuedSeq(): bigint {
    return this.highest
  }

  queued(seq: bigint): void {
    if (seq <= this.highest) return
    if (seq > this.acked && seq - this.highest > SKIPPED_SEQUENCES_PER_TERM) {
      this.skips.push({ after: this.highest, before: seq })
    }
    this.highest = seq
  }

  acknowledged(seq: bigint): void {
    if (seq > this.acked) this.acked = seq
    while (this.skips[0] && this.skips[0].before <= this.acked) this.skips.shift()
  }

  get closed(): boolean {
    let unacknowledged = this.highest - this.acked
    for (const { after, before } of this.skips) {
      unacknowledged -= before - (after > this.acked ? after : this.acked) - 1n
    }
    return unacknowledged > BigInt(this.maxUnacknowledgedChanges)
  }
}
