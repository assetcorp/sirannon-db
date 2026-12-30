/**
 * Limits the memory that operations of one registry hold at the same time. Operations start in the order of their calls.
 *
 * @internal
 */
export class ByteBudget {
  private used = 0
  private readonly waiting: { bytes: number; start: () => void }[] = []

  constructor(private readonly limit: number) {}

  /**
   * Runs an operation once the budget has room for it.
   *
   * @param bytes - The memory that the operation holds. An operation above the whole budget runs alone.
   * @param operation - The operation.
   * @returns What the operation returns.
   */
  async run<T>(bytes: number, operation: () => Promise<T>): Promise<T> {
    const taken = Math.min(bytes, this.limit)
    if (this.waiting.length > 0 || this.used + taken > this.limit) {
      await new Promise<void>(start => this.waiting.push({ bytes: taken, start }))
    } else {
      this.used += taken
    }
    try {
      return await operation()
    } finally {
      this.used -= taken
      this.startWaiting()
    }
  }

  private startWaiting(): void {
    for (let first = this.waiting[0]; first !== undefined; first = this.waiting[0]) {
      if (this.used + first.bytes > this.limit) return
      this.waiting.shift()
      this.used += first.bytes
      first.start()
    }
  }
}
