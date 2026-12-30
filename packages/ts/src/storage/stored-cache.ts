import type { CacheTrimmer } from './cache-limits.js'
import type { NativePages } from './native-pages.js'
import type { SharedStorage } from './shared-storage.js'

/**
 * What {@link StoredCache} needs from the database whose pages it counts.
 *
 * @internal
 */
export interface StoredCacheParts {
  /** The object that stands for the database in the total of the registry. */
  owner: object
  native: NativePages
  trimmer: CacheTrimmer
  shared: SharedStorage
  /** Returns the most bytes of uploaded pages that stay on disk. */
  maxBytes: () => number
  /** Returns whether every page stays on disk, because the database leaves the store. */
  keepsEveryPage: () => boolean
}

/**
 * Counts the uploaded pages of one database on disk, and keeps them within their limit.
 *
 * @internal
 */
export class StoredCache {
  private ended = false

  constructor(private readonly parts: StoredCacheParts) {}

  /**
   * Adds the latest count to the total of the registry.
   *
   * @returns The number of bytes that uploaded pages take on disk.
   */
  count(): number {
    const { owner, native, shared, keepsEveryPage } = this.parts
    const { cached, pageSize } = native.status()
    const bytes = keepsEveryPage() ? 0 : cached * pageSize
    shared.cachedBytes.set(owner, bytes)
    return bytes
  }

  /** Counts the pages after a change, and removes some of them above the limit. */
  note(): void {
    if (this.ended) return
    const { trimmer, shared, maxBytes } = this.parts
    const limit = maxBytes()
    if (this.count() > limit) {
      trimmer.trim(limit).then(
        () => {
          if (!this.ended) this.count()
        },
        () => undefined,
      )
    }
    shared.onCacheGrowth()
  }

  /**
   * Removes the least recently used pages until the rest take at most a number of bytes.
   *
   * @param bytes - The most bytes that stay on disk.
   * @returns The number of bytes that the removal frees.
   */
  async trimTo(bytes: number): Promise<number> {
    if (this.ended || this.parts.keepsEveryPage()) return 0
    const freed = await this.parts.trimmer.trim(bytes)
    if (!this.ended) this.count()
    return freed
  }

  /**
   * Removes the least recently used pages of the database from disk.
   *
   * @param bytes - The number of bytes to free.
   * @returns The number of bytes that the removal frees.
   */
  async shrinkBy(bytes: number): Promise<number> {
    return this.ended ? 0 : this.trimTo(Math.max(0, this.count() - bytes))
  }

  /** Keeps the count as it is from here on, because the files close. */
  end(): void {
    this.ended = true
  }
}
