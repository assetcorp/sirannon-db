/**
 * Starts the uploads of one database one at a time, either after an interval or at once.
 *
 * @internal
 */
export class UploadSchedule {
  private timer: ReturnType<typeof setTimeout> | null = null
  private running: Promise<void> | null = null
  private next: Promise<void> | null = null
  private suspended = false
  private waitsSince: number | null = null

  /**
   * @param work - Uploads what waits on disk.
   * @param intervalMs - Returns the longest that a write waits before its upload starts.
   */
  constructor(
    private readonly work: () => Promise<void>,
    private readonly intervalMs: () => number,
  ) {}

  /**
   * Starts an upload once the interval passes, unless one is due before then. The interval counts from the first call
   * after the last upload, so a suspension or a change of the interval leaves the earlier wait in the count.
   */
  startLater(): void {
    if (this.suspended || this.timer !== null) return
    this.waitsSince ??= performance.now()
    const remainingMs = Math.max(0, this.intervalMs() - (performance.now() - this.waitsSince))
    this.timer = setTimeout(() => {
      this.timer = null
      this.startNow()
    }, remainingMs)
    this.timer.unref?.()
  }

  /** Starts an upload at once, or as soon as the one under way settles. */
  startNow(): void {
    if (this.suspended || this.next !== null) return
    this.run().catch(() => undefined)
  }

  /**
   * Uploads every write that commits before this call.
   *
   * @returns A promise that settles with the upload that starts after this call.
   */
  run(): Promise<void> {
    if (this.running === null) return this.start()
    this.next ??= this.running
      .catch(() => undefined)
      .then(() => {
        this.next = null
        return this.running ?? this.start()
      })
    return this.next
  }

  private start(): Promise<void> {
    this.clearTimer()
    this.waitsSince = null
    const running = this.work().finally(() => {
      this.running = null
    })
    this.running = running
    return running
  }

  private clearTimer(): void {
    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null
  }

  /** Lets only {@link UploadSchedule.run} start an upload until {@link UploadSchedule.resume}. */
  suspend(): void {
    this.suspended = true
    this.clearTimer()
  }

  /** Lets the interval and {@link UploadSchedule.startNow} start uploads again. */
  resume(): void {
    this.suspended = false
  }

  /** Resolves once no upload is under way. */
  async settled(): Promise<void> {
    while (this.running !== null || this.next !== null) await (this.next ?? this.running)?.catch(() => undefined)
  }
}
