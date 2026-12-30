import { randomBytes } from 'node:crypto'
import { StorageError } from '../core/storage/errors.js'
import { DraftIndex } from './draft-index.js'
import { DIGEST_BYTES, lockBytePage, PAGE_LEVEL } from './format.js'
import type { NativePages } from './native-pages.js'
import type { BlockCache } from './page-index.js'
import type { PieceTable } from './piece-table.js'
import { PieceWriter } from './piece-writer.js'
import type { RestoredState } from './restored-state.js'
import type { StoreClient } from './store-client.js'

const PART_BYTES = 4 * 1024 * 1024

/**
 * What {@link PageCopy} needs from the restore that it belongs to.
 *
 * @internal
 */
export interface PageCopyParts {
  client: StoreClient
  cache: BlockCache
  /** The native layer of the restored file, which has the key of an encrypted database. */
  native: NativePages
  state: RestoredState
  writerId: string
  pageSize: number
  /** The number of pages in the copy. */
  pages: number
}

/**
 * Stores the bytes of a whole database file as pieces while they arrive, so that the disk holds none of them.
 *
 * @internal
 */
export class PageCopy {
  private readonly table: PieceTable
  private readonly writer: PieceWriter
  private readonly index: DraftIndex
  private readonly totalBytes: number
  private storedBytes = 0
  private part: Buffer
  private filled = 0

  constructor(private readonly parts: PageCopyParts) {
    const { client, cache, state, writerId, pageSize, pages } = parts
    this.table = state.table.copy()
    this.writer = new PieceWriter(client, { term: state.term, writerId }, this.table, state.nextPiece)
    this.index = new DraftIndex(state.index, client, cache, this.writer, this.table, pageSize)
    this.totalBytes = pages * pageSize
    this.part = this.nextPart()
  }

  private nextPart(): Buffer {
    return Buffer.allocUnsafe(Math.min(PART_BYTES, this.totalBytes - this.storedBytes))
  }

  /**
   * Takes the next bytes of the file, and waits while the store has too many pieces to take.
   *
   * @param bytes - The bytes, which the caller can change once the promise resolves.
   */
  async add(bytes: Uint8Array): Promise<void> {
    for (let at = 0; at < bytes.length; ) {
      if (this.part.length === 0) {
        throw new StorageError('The full copy is longer than the length in its record', 'STORAGE_CORRUPT')
      }
      const taken = bytes.subarray(at, at + this.part.length - this.filled)
      this.part.set(taken, this.filled)
      this.filled += taken.length
      at += taken.length
      if (this.filled === this.part.length) await this.storePart()
    }
  }

  private async storePart(): Promise<void> {
    const { native, pageSize } = this.parts
    const { part } = this
    const firstPage = this.storedBytes / pageSize + 1
    const pages = Uint32Array.from({ length: part.length / pageSize }, (_, i) => firstPage + i)
    this.storedBytes += part.length
    this.part = this.nextPart()
    this.filled = 0

    const { digests, interior } = await native.describe(pages, part)
    const lockPage = lockBytePage(pageSize)
    const kept = Array.from(pages.keys()).filter(at => pages[at] !== lockPage)
    const entries = kept.map(at =>
      this.writer.add(
        PAGE_LEVEL,
        firstPage + at,
        part.subarray(at * pageSize, (at + 1) * pageSize),
        digests.subarray(at * DIGEST_BYTES, (at + 1) * DIGEST_BYTES),
      ),
    )
    await this.index.setPages(
      kept.map(at => firstPage + at),
      entries,
      i => interior[kept[i] ?? 0] !== 0,
    )
    await this.writer.makeRoom()
  }

  /** Stores the last piece, and makes the copy the newest index of the restored database. */
  async finish(): Promise<void> {
    const { state, writerId, pageSize, pages } = this.parts
    if (this.storedBytes !== this.totalBytes) {
      throw new StorageError('The full copy is shorter than the length in its record', 'STORAGE_CORRUPT')
    }
    const finished = await this.index.finish(pages, true)
    const piece = await this.writer.finish(
      () => 0,
      () => null,
    )
    const root = {
      ...finished,
      complete: false,
      replacement: false,
      databaseId: state.databaseId,
      lineage: state.root.lineage,
      term: state.term,
      commitId: randomBytes(16).toString('hex'),
      sequence: 0n,
      order: 0n,
      pageSize,
      pieces: this.table.records(),
      holds: [],
    }
    await state.advance({ piece, root, bytes: Buffer.alloc(0) }, this.table, writerId)
  }

  /** Waits for every started request to settle, after a restore that stops. */
  async abandon(): Promise<void> {
    await this.writer.settle()
  }
}
