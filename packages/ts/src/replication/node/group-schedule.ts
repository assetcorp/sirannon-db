/** Spreads one pass over the hosted groups across the interval.
 * @internal
 */
export class GroupSchedule {
  private readonly slots: Set<() => void>[]
  private readonly timer: ReturnType<typeof setInterval>
  private next = 0
  private current = 0

  constructor(intervalMs: number, stepMs: number) {
    this.slots = Array.from({ length: Math.ceil(intervalMs / stepMs) }, () => new Set())
    this.timer = setInterval(() => {
      const slot = this.slots[this.current]
      this.current = (this.current + 1) % this.slots.length
      for (const tick of slot) tick()
    }, stepMs)
    this.timer.unref()
  }

  add(tick: () => void): () => void {
    const slot = this.slots[this.next]
    this.next = (this.next + 1) % this.slots.length
    slot.add(tick)
    return () => slot.delete(tick)
  }

  stop(): void {
    clearInterval(this.timer)
    for (const slot of this.slots) slot.clear()
  }
}
