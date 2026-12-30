import {
  DIRECTORY_ENTRY_BYTES,
  type DirectoryEntry,
  indexEntry,
  MAX_PIECE_CONTENT_BYTES,
  TRAILER_BYTES,
} from './format.js'
import { encodePieceEnd } from './piece-format.js'
import type { PieceTable } from './piece-table.js'
import type { StoreClient } from './store-client.js'

const PARALLEL_PIECES = 2

/**
 * Identifies the writer of the pieces in one upload.
 *
 * @internal
 */
export interface PieceAuthor {
  term: bigint
  writerId: string
}

/**
 * Reports that another writer holds the index that an upload needs.
 *
 * @internal
 */
export class PieceTaken extends Error {
  constructor(readonly piece: number) {
    super(`Another writer holds piece ${piece}`)
    this.name = 'PieceTaken'
  }
}

/**
 * Records on disk that a writer can send a piece to an index, before the request leaves this node.
 *
 * @internal
 */
export interface PieceReservations {
  /** The index of the first piece to write. */
  readonly nextPiece: number
  /**
   * Records one index.
   *
   * @param writerId - The identifier of the writer.
   * @param piece - The index.
   */
  reserve(writerId: string, piece: number): Promise<void>
}

/**
 * Stores one piece under an index, and accepts a piece that an earlier try of the same call stores. An earlier try holds
 * every byte of the piece, so the call compares the whole content.
 *
 * @param client - The client of the database.
 * @param piece - The index of the piece.
 * @param bytes - The bytes of the piece, which end in a trailer.
 * @throws A {@link PieceTaken} when the store holds another piece at that index.
 * @internal
 */
export async function storePiece(client: StoreClient, piece: number, bytes: Buffer): Promise<void> {
  if (await client.write(piece, bytes)) return
  const contentBytes = bytes.length - TRAILER_BYTES
  const holds = async (offset: number, length: number): Promise<boolean> => {
    const held = await client.readRange(piece, offset, length).catch(() => null)
    return held?.equals(bytes.subarray(offset, offset + length)) === true
  }
  if (!(await holds(contentBytes, TRAILER_BYTES))) throw new PieceTaken(piece)
  if (contentBytes > 0 && !(await holds(0, contentBytes))) throw new PieceTaken(piece)
}

/**
 * Packs the pages and index blocks of one upload into pieces, and stores the piece with the root after every other one.
 *
 * @internal
 */
export class PieceWriter {
  private content: Uint8Array[] = []
  private contentBytes = 0
  private directory: DirectoryEntry[] = []
  private readonly storing = new Set<Promise<void>>()
  private readonly sending = new Map<number, Buffer>()
  private failure: { error: unknown } | null = null
  private piece: number

  /**
   * @param client - The client of the database.
   * @param author - The term and the identifier of this writer.
   * @param table - The live bytes of each piece, which the writer updates.
   * @param reservations - The index of the first piece to write, and the record of the indices on disk.
   */
  constructor(
    private readonly client: StoreClient,
    private readonly author: PieceAuthor,
    private readonly table: PieceTable,
    private readonly reservations: PieceReservations,
  ) {
    this.piece = reservations.nextPiece
  }

  /** The index of the piece that the next bytes go into. */
  get currentPiece(): number {
    return this.piece
  }

  /**
   * Adds a page or a block, and starts a new piece when the current one is full.
   *
   * @param level - Zero for a page, and the level of the block otherwise.
   * @param number - The page number, or the position of the block in its level.
   * @param bytes - The bytes, which the caller leaves unchanged until {@link PieceWriter.finish} settles.
   * @param digest - The digest of the bytes.
   * @returns The index entry that locates the bytes.
   */
  add(level: number, number: number, bytes: Uint8Array, digest: Uint8Array): Buffer {
    if (this.contentBytes > 0 && this.contentBytes + bytes.length > MAX_PIECE_CONTENT_BYTES) {
      this.store(this.piece, this.seal(null))
      this.piece++
    }
    const entry = indexEntry(this.piece, this.contentBytes, digest)
    this.content.push(bytes)
    this.contentBytes += bytes.length
    this.directory.push({ level, number, length: bytes.length })
    this.table.add(this.piece, bytes.length)
    return entry
  }

  /**
   * Returns bytes that this upload adds and that memory holds, because the store can lack their piece.
   *
   * @param piece - The index of the piece.
   * @param offset - The position of the first byte in the piece.
   * @param length - The number of bytes.
   * @returns The bytes, or `null` when the store holds the piece.
   */
  held(piece: number, offset: number, length: number): Uint8Array | null {
    const sent = this.sending.get(piece)
    if (sent) return sent.subarray(offset, offset + length)
    if (piece !== this.piece) return null
    let at = 0
    for (const bytes of this.content) {
      if (at === offset) return bytes.subarray(0, length)
      at += bytes.length
    }
    return null
  }

  private seal(root: Buffer | null): Buffer {
    const end = encodePieceEnd(this.directory, root, this.author.term, this.author.writerId)
    const bytes = Buffer.concat([...this.content, end])
    this.table.setLength(this.piece, bytes.length)
    this.content = []
    this.contentBytes = 0
    this.directory = []
    return bytes
  }

  private store(piece: number, bytes: Buffer): void {
    this.sending.set(piece, bytes)
    const storing = this.send(piece, bytes)
      .catch(error => {
        this.failure ??= { error }
      })
      .finally(() => {
        this.storing.delete(storing)
        this.sending.delete(piece)
      })
    this.storing.add(storing)
  }

  private async send(piece: number, bytes: Buffer): Promise<void> {
    await this.reservations.reserve(this.author.writerId, piece)
    await storePiece(this.client, piece, bytes)
  }

  /** Waits until the store takes enough pieces for the upload to add more, and throws the first failure. */
  async makeRoom(): Promise<void> {
    while (this.storing.size >= PARALLEL_PIECES) await Promise.race(this.storing)
    if (this.failure) throw this.failure.error
  }

  /** Waits for every started request to settle, so that a new upload knows which indices are taken. */
  async settle(): Promise<void> {
    await Promise.all(this.storing)
  }

  /**
   * Stores the last piece, which holds the root of the upload, once the store has every other piece.
   *
   * @param rootBytes - The length of the encoded root, which is zero for an upload without a root.
   * @param encode - Returns the encoded root after the table has the length of the last piece, or `null` for an upload
   * without a root.
   * @returns The index of the last piece.
   */
  async finish(rootBytes: (pieces: number) => number, encode: () => Buffer | null): Promise<number> {
    await this.settle()
    if (this.failure) throw this.failure.error
    this.table.add(this.piece, 0)
    const end = this.directory.length * DIRECTORY_ENTRY_BYTES + rootBytes(this.table.size) + TRAILER_BYTES
    this.table.setLength(this.piece, this.contentBytes + end)
    await this.send(this.piece, this.seal(encode()))
    return this.piece
  }
}
