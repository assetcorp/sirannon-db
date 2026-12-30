import type { ChangeLogGap } from '../core/cdc/change-log-gaps.js'

export class DeviceWindow {
  private highest: bigint
  private acked: bigint

  constructor(
    baselineSeq: bigint,
    private readonly maxUnacknowledgedChanges: number,
    private readonly logGaps: () => readonly ChangeLogGap[],
  ) {
    this.highest = baselineSeq
    this.acked = baselineSeq
  }

  get highestQueuedSeq(): bigint {
    return this.highest
  }

  queued(seq: bigint): void {
    if (seq > this.highest) this.highest = seq
  }

  acknowledged(seq: bigint): void {
    if (seq > this.acked) this.acked = seq
  }

  get closed(): boolean {
    const limit = BigInt(this.maxUnacknowledgedChanges)
    let unacknowledged = this.highest - this.acked
    if (unacknowledged <= limit) return false
    for (const { after, through } of this.logGaps()) {
      const from = after > this.acked ? after : this.acked
      const to = through < this.highest ? through : this.highest
      if (to > from) unacknowledged -= to - from
    }
    return unacknowledged > limit
  }
}
