import { StorageError } from '../core/storage/errors.js'
import {
  blockDigest,
  blockLength,
  ENTRIES_PER_BLOCK,
  ENTRY_BYTES,
  INTERIOR_ENTRY_BYTES,
  lockBytePage,
  type StoredRoot,
} from './format.js'
import type { StoreClient } from './store-client.js'

/**
 * Keeps index blocks in memory for every database of a registry, and removes the least recently used one first.
 *
 * @internal
 */
export class BlockCache {
  private readonly blocks = new Map<string, Buffer>()
  private readonly loading = new Map<string, Promise<Buffer>>()
  private heldBytes = 0

  constructor(private readonly maxBytes: number) {}

  /**
   * Returns the block with a digest, and loads it when memory lacks it.
   *
   * @param digest - The digest of the block.
   * @param load - Reads the block from the store and checks it.
   * @returns The block, which the caller leaves unchanged.
   */
  async get(digest: Uint8Array, load: () => Promise<Buffer>): Promise<Buffer> {
    const key = Buffer.from(digest.buffer, digest.byteOffset, digest.byteLength).toString('latin1')
    const held = this.blocks.get(key)
    if (held) {
      this.blocks.delete(key)
      this.blocks.set(key, held)
      return held
    }
    const pending = this.loading.get(key)
    if (pending) return pending
    const loading = load()
      .then(block => {
        this.keep(key, block)
        return block
      })
      .finally(() => this.loading.delete(key))
    this.loading.set(key, loading)
    return loading
  }

  /**
   * Keeps a block that an upload writes, because the next upload changes it again in most cases.
   *
   * @param digest - The digest of the block.
   * @param block - The block, which the caller leaves unchanged from here on.
   */
  put(digest: Buffer, block: Buffer): void {
    this.keep(digest.toString('latin1'), block)
  }

  private keep(key: string, block: Buffer): void {
    const earlier = this.blocks.get(key)
    if (earlier) this.heldBytes -= earlier.length
    this.blocks.delete(key)
    this.blocks.set(key, block)
    this.heldBytes += block.length
    for (const [oldest, bytes] of this.blocks) {
      if (this.heldBytes <= this.maxBytes) return
      this.blocks.delete(oldest)
      this.heldBytes -= bytes.length
    }
  }
}

/**
 * Reads a block at the position in its index entry and checks its digest. The read runs again once when the check
 * fails, because a store can return damaged bytes for one request.
 *
 * @param client - The client of the database.
 * @param entry - The index entry of the block.
 * @param length - The length of the block.
 * @returns The block.
 * @throws A `StorageError` with `STORAGE_CORRUPT` when both reads fail the check.
 * @internal
 */
export async function readStoredBlock(client: StoreClient, entry: Buffer, length: number): Promise<Buffer> {
  const piece = entry.readUInt32BE(0)
  const digest = entry.subarray(8)
  for (let attempt = 0; attempt < 2; attempt++) {
    const block = await client.readRange(piece, entry.readUInt32BE(4), length)
    if (blockDigest(block).equals(digest)) return Buffer.from(block)
  }
  throw new StorageError(`An index block in piece ${piece} of '${client.name}' fails its check`, 'STORAGE_CORRUPT')
}

/**
 * Finds the pages of one root in the store through its index blocks.
 *
 * @internal
 */
export class PageIndex {
  private readonly lockPage: number

  constructor(
    private readonly client: StoreClient,
    private readonly cache: BlockCache,
    readonly root: StoredRoot,
  ) {
    this.lockPage = root.pageSize === 0 ? 0 : lockBytePage(root.pageSize)
  }

  /**
   * Returns the index entry of one block.
   *
   * @param level - The level of the block, where 1 is the lowest one.
   * @param number - The position of the block in its level.
   * @returns The 24 bytes of the entry.
   */
  async blockEntry(level: number, number: number): Promise<Buffer> {
    if (level === this.root.depth) return this.root.index
    const parent = await this.block(level + 1, Math.floor(number / ENTRIES_PER_BLOCK))
    const at = (number % ENTRIES_PER_BLOCK) * ENTRY_BYTES
    return parent.subarray(at, at + ENTRY_BYTES)
  }

  /**
   * Returns one index block.
   *
   * @param level - The level of the block.
   * @param number - The position of the block in its level.
   * @returns The block, which the caller leaves unchanged.
   */
  async block(level: number, number: number): Promise<Buffer> {
    const entry = await this.blockEntry(level, number)
    const length = blockLength(this.root.pages, level, number)
    return this.cache.get(entry.subarray(8), () => readStoredBlock(this.client, entry, length))
  }

  /**
   * Returns the index entry of one page.
   *
   * @param page - The page number.
   * @returns The 24 bytes of the entry, or `null` for a page that the root lacks and for SQLite's lock-byte page.
   */
  async pageEntry(page: number): Promise<Buffer | null> {
    if (page < 1 || page > this.root.pages || page === this.lockPage) return null
    return this.blockEntry(0, page - 1)
  }

  /**
   * Returns the entries of every interior page, which hold the paths to the rows of each table and index.
   *
   * @returns The entries in page order, each with its page number before it, or an empty buffer when the root lists none.
   */
  async interiorEntries(): Promise<Buffer> {
    const { interior, interiorCount } = this.root
    if (interiorCount === 0) return Buffer.alloc(0)
    return this.cache.get(interior.subarray(8), () =>
      readStoredBlock(this.client, interior, interiorCount * INTERIOR_ENTRY_BYTES),
    )
  }
}
