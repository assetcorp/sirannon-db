import { setTimeout as delay } from 'node:timers/promises'
import type { DatabaseSnapshot } from '../core/backup/database-snapshot.js'
import { StorageError } from '../core/storage/errors.js'
import { lockBytePage } from './format.js'
import { readPages } from './page-fetcher.js'
import { type BlockCache, PageIndex } from './page-index.js'
import type { CommitListener, PinnedRoot } from './root-pins.js'
import type { StoreClient } from './store-client.js'

const PART_BYTES = 8 * 1024 * 1024
const PART_TRIES = 4
const FIRST_RETRY_DELAY_MS = 500

class RootSnapshot implements DatabaseSnapshot {
  private readonly index: PageIndex

  constructor(
    private readonly client: StoreClient,
    cache: BlockCache,
    private readonly pinned: PinnedRoot,
    readonly takenAt: number,
    private readonly signal: AbortSignal,
    readonly release: () => void,
  ) {
    this.index = new PageIndex(client, cache, pinned.root)
  }

  get pageSize(): number {
    return this.pinned.root.pageSize
  }

  get pageCount(): number {
    return this.pinned.root.pages
  }

  async *read(): AsyncGenerator<Uint8Array> {
    if (this.pageCount === 0) return
    const step = Math.floor(PART_BYTES / this.pageSize)
    let next: Promise<Buffer> | null = this.readPart(1, step)
    for (let from = 1 + step; next !== null; from += step) {
      const part: Buffer = await next
      next = from <= this.pageCount ? this.readPart(from, step) : null
      next?.catch(() => undefined)
      yield part
    }
  }

  private async readPart(from: number, step: number): Promise<Buffer> {
    for (let attempt = 1; ; attempt++) {
      this.signal.throwIfAborted()
      try {
        return await this.fetchPart(from, Math.min(from + step - 1, this.pageCount))
      } catch (err) {
        const isTransient = err instanceof StorageError && err.code === 'STORAGE_UNAVAILABLE'
        if (!isTransient || attempt === PART_TRIES) throw err
        await delay(FIRST_RETRY_DELAY_MS * 2 ** attempt)
      }
    }
  }

  private async fetchPart(from: number, to: number): Promise<Buffer> {
    const { pageSize } = this
    const lockPage = lockBytePage(pageSize)
    const located: { page: number; entry: Buffer }[] = []
    for (let page = from; page <= to; page++) {
      const entry = await this.index.pageEntry(page)
      if (entry !== null && entry.readUInt32BE(0) !== 0) located.push({ page, entry })
      else if (page !== lockPage) {
        throw new StorageError(`The root of '${this.client.name}' has no position for page ${page}`, 'STORAGE_CORRUPT')
      }
    }
    const contents = await readPages(this.client, pageSize, located)
    if (located.length === to - from + 1) return Buffer.concat(contents)
    const part = Buffer.alloc((to - from + 1) * pageSize)
    for (const [i, { page }] of located.entries()) contents[i]?.copy(part, (page - from) * pageSize)
    return part
  }
}

/**
 * Opens the roots of one database for its backups, which read every page from the store and leave the pages on disk as
 * they are.
 *
 * @internal
 */
export class RootSnapshots {
  private ending = new AbortController()

  /**
   * @param client - The client of the database.
   * @param cache - Keeps the index blocks in memory.
   * @param pin - Uploads every committed write, and keeps the pieces of the new root in the store.
   */
  constructor(
    private readonly client: StoreClient,
    private readonly cache: BlockCache,
    private readonly pin: (atCommit: CommitListener) => Promise<PinnedRoot>,
  ) {}

  /**
   * Uploads every committed write, and opens the root that describes them.
   *
   * @returns The whole database at that commit, which the caller releases.
   */
  async open(): Promise<DatabaseSnapshot> {
    const { signal } = this.ending
    let takenAt = Date.now()
    const pinned = await this.pin(async () => {
      takenAt = Date.now()
    })
    return new RootSnapshot(this.client, this.cache, pinned, takenAt, signal, () => pinned.release())
  }

  /** Fails every read of an open snapshot, because the database closes. */
  end(): void {
    this.ending.abort(new StorageError(`The database '${this.client.name}' closes during a backup`, 'STORAGE_CONFLICT'))
    this.ending = new AbortController()
  }
}
