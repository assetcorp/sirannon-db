import { DIGEST_BYTES } from './format.js'
import type { NativePages } from './native-pages.js'
import type { PageIndex } from './page-index.js'

const KEPT_SHARE = 0.9
const MOST_PAGES_PER_ROUND = 4096
const MOST_IDLE_ROUNDS = 2

/**
 * Removes uploaded pages of one database from disk. It removes the least recently used rows first, and the pages with the
 * paths to them last.
 *
 * @internal
 */
export class CacheTrimmer {
  private trimming: Promise<number> | null = null
  private limit = 0
  private stopped = false
  /** A number that grows each time that uploaded pages leave the disk. */
  removals = 0

  /**
   * @param native - The native layer that holds the pages.
   * @param index - Returns the index of the newest root.
   * @param isFetching - Returns whether a fetch of a page is under way, during which the page stays on disk.
   */
  constructor(
    private readonly native: NativePages,
    private readonly index: () => PageIndex | null,
    private readonly isFetching: (page: number) => boolean,
  ) {}

  /**
   * Removes pages until the uploaded ones take at most 90% of a limit, when they take more than the limit.
   *
   * @param maxBytes - The limit.
   * @returns The number of bytes that the removal frees.
   */
  trim(maxBytes: number): Promise<number> {
    if (this.stopped) return Promise.resolve(0)
    if (this.trimming !== null) {
      return maxBytes >= this.limit ? this.trimming : this.trimFurther(this.trimming, maxBytes)
    }
    const { cached, pageSize } = this.native.status()
    if (cached * pageSize <= maxBytes) return Promise.resolve(0)
    this.limit = maxBytes
    this.trimming = this.removeDownTo(Math.floor((maxBytes * KEPT_SHARE) / pageSize)).finally(() => {
      this.trimming = null
    })
    return this.trimming
  }

  private async trimFurther(trimming: Promise<number>, maxBytes: number): Promise<number> {
    const freed = await trimming
    return freed + (await this.trim(maxBytes))
  }

  /** Resolves once no removal is under way. */
  async settled(): Promise<void> {
    await this.trimming?.catch(() => undefined)
  }

  /** Waits for a removal that is under way, and keeps later calls from starting another one. */
  stop(): Promise<void> {
    this.stopped = true
    return this.settled()
  }

  private async removeDownTo(keptPages: number): Promise<number> {
    let removed = 0
    for (const withInterior of [false, true]) {
      let idleRounds = 0
      while (idleRounds < MOST_IDLE_ROUNDS && !this.stopped) {
        const excess = this.native.status().cached - keptPages
        if (excess <= 0) break
        const pages = this.native
          .candidates(Math.min(excess, MOST_PAGES_PER_ROUND), withInterior)
          .filter(page => !this.isFetching(page))
        const freed = pages.length === 0 ? 0 : await this.remove(pages)
        removed += freed
        if (freed > 0) this.removals++
        idleRounds = freed === 0 ? idleRounds + 1 : 0
      }
    }
    return removed * this.native.status().pageSize
  }

  private async remove(pages: Uint32Array): Promise<number> {
    if (this.native.status().verified) return this.native.remove(pages)
    const index = this.index()
    if (index === null) return 0
    const digests = await Promise.all(
      Array.from(pages, async page => (await index.pageEntry(page))?.subarray(8) ?? Buffer.alloc(DIGEST_BYTES)),
    )
    return this.native.remove(pages, Buffer.concat(digests))
  }
}
