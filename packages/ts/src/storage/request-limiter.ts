/**
 * Limits the requests to object stores across every database of one registry. While requests wait, each caller gets
 * the next free slot in turn, so one database with a long queue delays the others by one request.
 *
 * @internal
 */
export class RequestLimiter {
  private active = 0
  private readonly waiting = new Map<object, (() => void)[]>()

  constructor(private readonly limit: number) {}

  /**
   * Sends one request once a slot is free.
   *
   * @param caller - The object that groups the requests of one database, so that the callers take turns.
   * @param request - Sends the request.
   * @returns What the request returns.
   */
  async run<T>(caller: object, request: () => Promise<T>): Promise<T> {
    if (this.active < this.limit) this.active++
    else await this.turn(caller)
    try {
      return await request()
    } finally {
      this.release()
    }
  }

  private turn(caller: object): Promise<void> {
    return new Promise(resolve => {
      const queue = this.waiting.get(caller)
      if (queue) queue.push(resolve)
      else this.waiting.set(caller, [resolve])
    })
  }

  private release(): void {
    const next = this.waiting.entries().next().value
    if (next === undefined) {
      this.active--
      return
    }
    const [caller, queue] = next
    const start = queue.shift()
    this.waiting.delete(caller)
    if (queue.length > 0) this.waiting.set(caller, queue)
    start?.()
  }
}
