import { StorageError } from '../core/storage/errors.js'
import {
  blockDigest,
  blockLength,
  countAtLevel,
  ENTRIES_PER_BLOCK,
  ENTRY_BYTES,
  INTERIOR_ENTRY_BYTES,
  INTERIOR_LEVEL,
  indexDepth,
  lockBytePage,
  MAX_INTERIOR_ENTRIES,
  type StoredRoot,
} from './format.js'
import { type BlockCache, type PageIndex, readStoredBlock } from './page-index.js'
import type { PieceTable } from './piece-table.js'
import type { PieceWriter } from './piece-writer.js'
import type { StoreClient } from './store-client.js'

const FULL_BLOCK_BYTES = ENTRIES_PER_BLOCK * ENTRY_BYTES
const MOST_CHANGED_BLOCKS = 1024
const PARALLEL_BLOCKS = 32
const BLOCK_KEY_SPACE = 2 ** 32
const NO_ENTRY = Buffer.alloc(ENTRY_BYTES)

/**
 * The position of the page index and of the interior block in the store, as a root records them.
 *
 * @internal
 */
export type FinishedIndex = Pick<StoredRoot, 'pages' | 'depth' | 'index' | 'interiorCount' | 'interior'>

function isEntry(entry: Buffer): boolean {
  return entry.readUInt32BE(0) !== 0
}

async function inBatches<T>(items: readonly T[], work: (item: T) => Promise<void>): Promise<void> {
  for (let at = 0; at < items.length; at += PARALLEL_BLOCKS) {
    await Promise.all(items.slice(at, at + PARALLEL_BLOCKS).map(work))
  }
}

/**
 * Builds the page index of the next root from the index of the newest one. Only the blocks that lead to a changed page
 * take memory and a place in the upload.
 *
 * @internal
 */
export class DraftIndex {
  private readonly changed = new Map<number, Buffer>()
  private readonly opening = new Map<number, Promise<Buffer>>()
  private readonly extendedLevels = new Set<number>()
  private readonly basePages: number
  private readonly baseDepth: number
  private topLevel: number
  private highestPage: number
  private interior: Map<number, Buffer> | null = null
  private interiorChanged = false
  private hasTooManyInteriorPages = false

  /**
   * @param base - The index of the newest root, or `null` before the first one.
   * @param client - The client of the database.
   * @param cache - The cache that keeps the blocks of the next root.
   * @param writer - The writer of the upload.
   * @param table - The live bytes of each piece, which this class reduces when it replaces an entry.
   * @param pageSize - The page size of the database.
   */
  constructor(
    private readonly base: PageIndex | null,
    private readonly client: StoreClient,
    private readonly cache: BlockCache,
    private readonly writer: PieceWriter,
    private readonly table: PieceTable,
    private readonly pageSize: number,
  ) {
    this.basePages = base?.root.pages ?? 0
    this.baseDepth = base?.root.depth ?? 0
    this.topLevel = this.baseDepth
    this.highestPage = this.basePages
  }

  private key(level: number, number: number): number {
    return level * BLOCK_KEY_SPACE + number
  }

  private lengthOf(level: number, number: number): number {
    const baseCount = level > this.baseDepth ? 0 : countAtLevel(this.basePages, level)
    if (number >= baseCount || (number === baseCount - 1 && this.extendedLevels.has(level))) return FULL_BLOCK_BYTES
    return blockLength(this.basePages, level, number)
  }

  private async entry(level: number, number: number): Promise<Buffer> {
    const parent = await this.view(level + 1, Math.floor(number / ENTRIES_PER_BLOCK))
    if (parent === null) {
      return level === this.baseDepth && number === 0 && this.base ? this.base.root.index : NO_ENTRY
    }
    const at = (number % ENTRIES_PER_BLOCK) * ENTRY_BYTES
    return at < parent.length ? parent.subarray(at, at + ENTRY_BYTES) : NO_ENTRY
  }

  private async view(level: number, number: number): Promise<Buffer | null> {
    const held = this.changed.get(this.key(level, number))
    if (held) return held
    if (level > this.topLevel) return null
    const entry = await this.entry(level, number)
    if (!isEntry(entry)) return null
    const length = this.lengthOf(level, number)
    return this.cache.get(entry.subarray(8), async () => {
      const waiting = this.writer.held(entry.readUInt32BE(0), entry.readUInt32BE(4), length)
      return waiting ? Buffer.from(waiting) : readStoredBlock(this.client, entry, length)
    })
  }

  private async open(level: number, number: number): Promise<Buffer> {
    const key = this.key(level, number)
    const held = this.changed.get(key)
    if (held) return held
    const pending = this.opening.get(key)
    if (pending) return pending
    const opening = this.view(level, number)
      .then(stored => {
        const block = Buffer.alloc(FULL_BLOCK_BYTES)
        if (stored) block.set(stored)
        else if (level === this.baseDepth + 1 && number === 0 && this.base) block.set(this.base.root.index)
        this.changed.set(key, block)
        this.topLevel = Math.max(this.topLevel, level)
        return block
      })
      .finally(() => this.opening.delete(key))
    this.opening.set(key, opening)
    return opening
  }

  private async openInterior(): Promise<Map<number, Buffer>> {
    if (this.interior) return this.interior
    const entries = new Map<number, Buffer>()
    const stored = this.base ? await this.base.interiorEntries() : Buffer.alloc(0)
    for (let at = 0; at < stored.length; at += INTERIOR_ENTRY_BYTES) {
      entries.set(stored.readUInt32BE(at), stored.subarray(at + 4, at + INTERIOR_ENTRY_BYTES))
    }
    this.interior = entries
    return entries
  }

  private get listsInterior(): boolean {
    if (this.hasTooManyInteriorPages) return false
    return this.basePages === 0 || (this.base !== null && this.base.root.interiorCount > 0)
  }

  /**
   * Records where the upload stores some pages.
   *
   * @param pages - The page numbers.
   * @param entries - The index entry of each page.
   * @param isInterior - Returns whether the page at a position holds the paths to rows. Omit it for a page that moves
   * between pieces with the same content.
   */
  async setPages(pages: ArrayLike<number>, entries: readonly Buffer[], isInterior?: (at: number) => boolean) {
    const numbers = Array.from(pages)
    const blocks = [...new Set(numbers.map(page => Math.floor((page - 1) / ENTRIES_PER_BLOCK)))]
    await inBatches(blocks, async number => void (await this.open(1, number)))
    const interior = this.listsInterior ? await this.openInterior() : null
    for (const [i, page] of numbers.entries()) {
      const entry = entries[i]
      const block = this.changed.get(this.key(1, Math.floor((page - 1) / ENTRIES_PER_BLOCK)))
      if (!entry || !block) continue
      const at = ((page - 1) % ENTRIES_PER_BLOCK) * ENTRY_BYTES
      const replaced = block.subarray(at, at + ENTRY_BYTES)
      if (isEntry(replaced)) this.table.release(replaced.readUInt32BE(0), this.pageSize)
      replaced.set(entry)
      this.highestPage = Math.max(this.highestPage, page)
      if (interior === null) continue
      const listed = interior.has(page)
      if (isInterior ? isInterior(i) : listed) interior.set(page, entry)
      else if (listed) interior.delete(page)
      else continue
      this.interiorChanged = true
    }
    if (interior !== null && interior.size > MAX_INTERIOR_ENTRIES) {
      this.hasTooManyInteriorPages = true
      interior.clear()
    }
    await this.writeOldestBlocks()
  }

  /**
   * Moves the pages and blocks of a piece into this upload when the next root uses them.
   *
   * @param piece - The index of the piece.
   * @param directory - The level, the number, and the offset of each page and block in the piece.
   * @param read - Returns the checked bytes of the pages at some offsets, each with its index entry.
   */
  async movePiece(
    piece: number,
    directory: readonly { level: number; number: number; offset: number }[],
    read: (entries: readonly { page: number; entry: Buffer }[]) => Promise<readonly Uint8Array[]>,
  ): Promise<void> {
    const used = (entry: Buffer, offset: number) =>
      entry.readUInt32BE(0) === piece && entry.readUInt32BE(4) === offset && isEntry(entry)
    const pages: { page: number; entry: Buffer }[] = []
    for (const { level, number, offset } of directory) {
      if (level === INTERIOR_LEVEL) {
        if (!this.base || !used(this.base.root.interior, offset)) continue
        await this.openInterior()
        this.interiorChanged = true
      } else if (level > 0) {
        if (used(await this.entry(level, number), offset)) await this.open(level, number)
      } else {
        const entry = await this.entry(0, number - 1)
        if (used(entry, offset)) pages.push({ page: number, entry: Buffer.from(entry) })
      }
    }
    if (pages.length === 0) return
    const contents = await read(pages)
    const moved = contents.map((bytes, i) =>
      this.writer.add(0, pages[i]?.page ?? 0, bytes, pages[i]?.entry.subarray(8) ?? NO_ENTRY),
    )
    await this.setPages(
      pages.map(({ page }) => page),
      moved,
    )
  }

  private async writeOldestBlocks(): Promise<void> {
    if (this.changed.size <= MOST_CHANGED_BLOCKS) return
    const lowest = [...this.changed].filter(([key]) => key < this.key(2, 0))
    for (const [key, block] of lowest.slice(0, lowest.length / 2)) {
      await this.write(1, key - this.key(1, 0), block)
    }
  }

  private async write(level: number, number: number, block: Buffer): Promise<Buffer> {
    const replaced = await this.entry(level, number)
    if (isEntry(replaced)) this.table.release(replaced.readUInt32BE(0), this.lengthOf(level, number))
    const digest = blockDigest(block)
    const entry = this.writer.add(level, number, block, digest)
    this.cache.put(digest, block.length === FULL_BLOCK_BYTES ? block : Buffer.from(block))
    this.changed.delete(this.key(level, number))
    if (block.length === FULL_BLOCK_BYTES && number === countAtLevel(this.basePages, level) - 1) {
      this.extendedLevels.add(level)
    }
    const parent = await this.open(level + 1, Math.floor(number / ENTRIES_PER_BLOCK))
    parent.set(entry, (number % ENTRIES_PER_BLOCK) * ENTRY_BYTES)
    await this.writer.makeRoom()
    return entry
  }

  private async cutTo(pages: number): Promise<void> {
    const depth = indexDepth(pages)
    const kept = (level: number) => (level > depth ? 0 : countAtLevel(pages, level))
    const highestDepth = indexDepth(this.highestPage)
    const top = highestDepth > depth ? await this.entry(highestDepth, 0) : NO_ENTRY
    if (isEntry(top)) this.table.release(top.readUInt32BE(0), this.lengthOf(highestDepth, 0))
    for (let level = 1; level <= highestDepth; level++) {
      const firstDropped = kept(level - 1)
      const blocks: number[] = []
      const end = countAtLevel(this.highestPage, level)
      for (let number = Math.floor(firstDropped / ENTRIES_PER_BLOCK); number < end; number++) blocks.push(number)
      await inBatches(blocks, async number => {
        const block = await this.view(level, number)
        if (block === null) return
        for (let at = 0; at < block.length; at += ENTRY_BYTES) {
          const child = number * ENTRIES_PER_BLOCK + at / ENTRY_BYTES
          if (child < firstDropped) continue
          const piece = block.readUInt32BE(at)
          if (piece !== 0) this.table.release(piece, level === 1 ? this.pageSize : this.lengthOf(level - 1, child))
        }
      })
    }
    for (let level = 1; level <= this.topLevel; level++) {
      for (const [key, block] of this.changed) {
        const number = key - this.key(level, 0)
        if (number < 0 || number >= BLOCK_KEY_SPACE) continue
        const holdsTopEntry = level === depth + 1 && number === 0
        if (number >= kept(level) && !holdsTopEntry) this.changed.delete(key)
        else block.fill(0, Math.max(0, kept(level - 1) - number * ENTRIES_PER_BLOCK) * ENTRY_BYTES)
      }
    }
    const interior = this.listsInterior ? await this.openInterior() : new Map<number, Buffer>()
    for (const page of interior.keys()) {
      if (page > pages && interior.delete(page)) this.interiorChanged = true
    }
  }

  private checkComplete(number: number, block: Buffer): void {
    const lockPage = lockBytePage(this.pageSize)
    for (let at = 0; at < block.length; at += ENTRY_BYTES) {
      const page = number * ENTRIES_PER_BLOCK + at / ENTRY_BYTES + 1
      if (block.readUInt32BE(at) === 0 && page !== lockPage) {
        throw new StorageError(`The upload of '${this.client.name}' lacks page ${page}`, 'STORAGE_CORRUPT')
      }
    }
  }

  private async finishInterior(): Promise<Pick<FinishedIndex, 'interiorCount' | 'interior'>> {
    const base = this.base?.root
    if (!this.interiorChanged || this.interior === null) {
      return { interiorCount: base?.interiorCount ?? 0, interior: base?.interior ?? NO_ENTRY }
    }
    if (base && base.interiorCount > 0) {
      this.table.release(base.interior.readUInt32BE(0), base.interiorCount * INTERIOR_ENTRY_BYTES)
    }
    const count = this.interior.size
    if (count === 0) return { interiorCount: 0, interior: NO_ENTRY }
    const block = Buffer.alloc(count * INTERIOR_ENTRY_BYTES)
    let at = 0
    for (const [page, entry] of [...this.interior].sort(([a], [b]) => a - b)) {
      block.writeUInt32BE(page, at)
      block.set(entry, at + 4)
      at += INTERIOR_ENTRY_BYTES
    }
    const digest = blockDigest(block)
    this.cache.put(digest, block)
    return { interiorCount: count, interior: this.writer.add(INTERIOR_LEVEL, 0, block, digest) }
  }

  /**
   * Adds every changed block to the upload.
   *
   * @param pages - The number of pages in the database at the commit of the next root.
   * @param complete - Whether the store holds every page of that commit, which this call then checks in each changed block.
   * @returns The position of the index and of the interior block.
   */
  async finish(pages: number, complete: boolean): Promise<FinishedIndex> {
    if (pages < this.highestPage) await this.cutTo(pages)
    const depth = indexDepth(pages)
    for (let level = 1; level <= depth; level++) {
      const last = countAtLevel(pages, level) - 1
      if (this.lengthOf(level, last) !== blockLength(pages, level, last)) await this.open(level, last)
    }
    let index: Buffer | null = null
    for (let level = 1; level <= depth; level++) {
      const start = this.key(level, 0)
      const blocks = [...this.changed].filter(([key]) => key >= start && key < start + BLOCK_KEY_SPACE)
      for (const [key, block] of blocks.sort(([a], [b]) => a - b)) {
        const number = key - start
        const content = block.subarray(0, blockLength(pages, level, number))
        if (complete && level === 1) this.checkComplete(number, content)
        const entry = await this.write(level, number, content)
        if (level === depth) index = entry
      }
    }
    index ??= depth === 0 ? NO_ENTRY : Buffer.from(await this.entry(depth, 0))
    return { pages, depth, index, ...(await this.finishInterior()) }
  }
}
