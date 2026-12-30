import { SKIPPED_SEQUENCES_PER_TERM } from '../core/cdc/change-log-gaps.js'

export class DeviceWindow {
  private readonly skips: { through: bigint; size: bigint }[] = []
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
    const size = seq - this.highest - 1n
    if (size >= SKIPPED_SEQUENCES_PER_TERM) this.skips.push({ through: seq, size })
    this.highest = seq
  }

  acknowledged(seq: bigint): void {
    if (seq > this.acked) this.acked = seq
    while (this.skips[0] && this.skips[0].through <= this.acked) this.skips.shift()
  }

  get closed(): boolean {
    let unacknowledged = this.highest - this.acked
    for (const skip of this.skips) unacknowledged -= skip.size
    return unacknowledged > BigInt(this.maxUnacknowledgedChanges)
  }
}
