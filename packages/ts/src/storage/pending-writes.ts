import { StorageError } from '../core/storage/errors.js'
import type { ResolvedStorage } from '../core/storage/options.js'
import type { NativePages } from './native-pages.js'
import type { SharedStorage } from './shared-storage.js'

/**
 * Counts the bytes of one database that wait on disk for an upload, and refuses a write once too many of them wait.
 *
 * @internal
 */
export class PendingWrites {
  private waiting = 0

  /**
   * @param native - The files of the database.
   * @param shared - The limits and the total of the registry.
   * @param options - Returns the options of the database.
   */
  constructor(
    private readonly native: NativePages,
    private readonly shared: SharedStorage,
    private readonly options: () => ResolvedStorage,
  ) {}

  /** Counts the bytes again. */
  count(): void {
    const { pageSize, pending, backlog, logFrames, logFramesCopied } = this.native.status()
    this.set((pending - backlog + Math.max(0, logFrames - logFramesCopied)) * pageSize)
  }

  /** Counts none of the bytes, because another node uploads them or the database closes. */
  clear(): void {
    this.set(0)
  }

  private set(bytes: number): void {
    this.waiting = bytes
    this.shared.waitingBytes.set(this, bytes)
  }

  /** Whether enough bytes wait for an upload to start before its interval passes. */
  get reachesUploadSize(): boolean {
    return this.waiting >= this.options().uploadPendingBytes
  }

  /**
   * Refuses a write while the bytes that wait for an upload reach a limit.
   *
   * @throws A `StorageError` with `STORAGE_PENDING_LIMIT`.
   */
  admit(): void {
    const { shared } = this
    const { maxPendingBytes } = this.options()
    const isBelowLimits = () =>
      this.waiting < maxPendingBytes && shared.waitingBytes.value < shared.limits.maxPendingBytes
    if (isBelowLimits()) return
    this.count()
    if (isBelowLimits()) return
    if (this.waiting >= maxPendingBytes) {
      throw new StorageError(
        `${this.waiting} bytes of writes wait for their upload to the object store, and maxPendingBytes allows ${maxPendingBytes}`,
        'STORAGE_PENDING_LIMIT',
      )
    }
    throw new StorageError(
      `The databases of this registry hold ${shared.waitingBytes.value} bytes that wait for their upload to the object store, and storageLimits.maxPendingBytes allows ${shared.limits.maxPendingBytes}`,
      'STORAGE_PENDING_LIMIT',
    )
  }
}
