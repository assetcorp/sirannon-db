import { randomBytes } from 'node:crypto'
import type { ResolvedStorageLimits } from '../core/storage/options.js'
import type { PageStore } from '../core/storage/types.js'
import { ByteBudget } from './byte-budget.js'
import { BlockCache } from './page-index.js'
import { RequestLimiter } from './request-limiter.js'
import { ThreadSet } from './worker-threads.js'

const BLOCK_CACHE_BYTES = 64 * 1024 * 1024
const UPLOAD_MEMORY_BYTES = 128 * 1024 * 1024
const LEAST_UPLOAD_MEMORY_BYTES = 1024 * 1024
const MOST_UPLOAD_MEMORY_BYTES = 48 * 1024 * 1024

/**
 * A total across the databases of one registry, to which each database adds its latest value.
 *
 * @internal
 */
export class SharedTotal {
  private readonly parts = new Map<object, number>()
  private sum = 0

  /** The total of every database. */
  get value(): number {
    return this.sum
  }

  /**
   * Replaces the value of one database.
   *
   * @param part - The object that stands for the database.
   * @param value - The latest value, where zero removes the database from the total.
   */
  set(part: object, value: number): void {
    this.sum += value - (this.parts.get(part) ?? 0)
    if (value === 0) this.parts.delete(part)
    else this.parts.set(part, value)
  }

  /** Returns the databases with a value, from the largest to the smallest. */
  largest(): object[] {
    return [...this.parts].sort(([, a], [, b]) => b - a).map(([part]) => part)
  }
}

/**
 * What the databases of one registry share in object storage mode.
 *
 * @internal
 */
export class SharedStorage {
  /** Identifies this process as a writer in every piece that it stores. */
  readonly writerId = randomBytes(16).toString('hex')
  readonly limiter: RequestLimiter
  readonly blocks = new BlockCache(BLOCK_CACHE_BYTES)
  private readonly uploadMemory = new ByteBudget(UPLOAD_MEMORY_BYTES)
  readonly readers: ThreadSet
  readonly writers: ThreadSet
  /** The bytes that wait on disk for an upload. */
  readonly waitingBytes = new SharedTotal()
  /** The bytes of uploaded pages on disk in the databases whose files are open. */
  readonly cachedBytes = new SharedTotal()
  private readonly failedAt = new WeakMap<PageStore, number>()

  /**
   * @param limits - The limits of the registry.
   * @param writerThreads - The number of threads that writers share.
   * @param onCacheGrowth - Called after a database gains uploaded pages on disk.
   */
  constructor(
    readonly limits: ResolvedStorageLimits,
    writerThreads: number,
    readonly onCacheGrowth: () => void,
  ) {
    this.limiter = new RequestLimiter(limits.parallelRequests)
    this.readers = new ThreadSet(limits.readThreads)
    this.writers = new ThreadSet(writerThreads)
  }

  /**
   * Starts an upload once the uploads of the registry leave enough memory for it.
   *
   * @param pendingBytes - The bytes that wait for the upload.
   * @param upload - The upload.
   * @returns What the upload returns.
   */
  withUploadMemory<T>(pendingBytes: number, upload: () => Promise<T>): Promise<T> {
    return this.uploadMemory.run(Math.min(pendingBytes + LEAST_UPLOAD_MEMORY_BYTES, MOST_UPLOAD_MEMORY_BYTES), upload)
  }

  /**
   * Records whether the last upload to a store succeeds.
   *
   * @param store - The store.
   * @param failed - `true` after a failure.
   */
  noteUpload(store: PageStore, failed: boolean): void {
    if (failed) this.failedAt.set(store, performance.now())
    else this.failedAt.delete(store)
  }

  /**
   * Returns whether an upload to a store fails within a recent interval, so that a close can skip its last upload.
   *
   * @param store - The store.
   * @param withinMs - The length of the interval.
   * @returns `true` after such a failure.
   */
  failsRecently(store: PageStore, withinMs: number): boolean {
    const at = this.failedAt.get(store)
    return at !== undefined && performance.now() - at < withinMs
  }
}
