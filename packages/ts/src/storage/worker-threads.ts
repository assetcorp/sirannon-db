/**
 * One worker thread, which every connection opened with its `pool` shares.
 *
 * @internal
 */
export interface StorageThread {
  readonly pool: { size: 1 }
  /** The requests that the thread has yet to answer. */
  pending: number
  /** The connections on the thread. */
  connections: number
}

/**
 * The worker threads that a registry shares between its databases in object storage mode. A statement holds its thread
 * while Sirannon fetches a page, so each new request takes a thread without pending requests when there is one.
 *
 * @internal
 */
export class ThreadSet {
  private readonly threads: StorageThread[] = []

  constructor(private readonly size: number) {}

  /** Returns a thread without pending requests, or `null` when every thread has some and the set is full. */
  idle(): StorageThread | null {
    let unused: StorageThread | null = null
    for (const thread of this.threads) {
      if (thread.pending > 0) continue
      if (thread.connections > 0) return thread
      unused ??= thread
    }
    if (unused !== null) return unused
    if (this.threads.length >= this.size) return null
    const thread: StorageThread = { pool: { size: 1 }, pending: 0, connections: 0 }
    this.threads.push(thread)
    return thread
  }

  /** Returns a thread without pending requests, or the one with the fewest. */
  pick(): StorageThread {
    const idle = this.idle()
    if (idle !== null) return idle
    return this.threads.reduce((best, thread) => (thread.pending < best.pending ? thread : best))
  }
}
