import { createHash, createHmac, hkdfSync, timingSafeEqual } from 'node:crypto'
import { StorageError } from '../core/storage/errors.js'

export const MAX_PIECE_CONTENT_BYTES = 16 * 1024 * 1024
export const ENTRIES_PER_BLOCK = 512
export const ENTRY_BYTES = 24
export const DIGEST_BYTES = 16
export const INTERIOR_ENTRY_BYTES = 28
export const MAX_INTERIOR_ENTRIES = 16_384
export const PAGE_LEVEL = 0
export const INTERIOR_LEVEL = 0xffffffff
export const DIRECTORY_ENTRY_BYTES = 12
export const TRAILER_BYTES = 40

const LOCK_BYTE_OFFSET = 0x40000000
const FORMAT_VERSION = 1
const COMPLETE = 1
const REPLACEMENT = 2
const ID_BYTES = 16
const PROOF_BYTES = 32
const PIECE_RECORD_BYTES = 12
const HOLD_BYTES = 28
const FIXED_ROOT_BYTES = 8 + 2 * ID_BYTES + 8 + ID_BYTES + 16 + 12 + ENTRY_BYTES + 4 + ENTRY_BYTES
const PROOF_KEY_INFO = 'sirannon storage root'

/**
 * Counts the bytes of one piece, and those bytes of it that a root refers to.
 *
 * @internal
 */
export interface PieceRecord {
  piece: number
  byteLength: number
  liveBytes: number
}

/**
 * Keeps the pieces of one root in the store until a time passes.
 *
 * @internal
 */
export interface PieceHold {
  id: string
  rootPiece: number
  expiresAt: number
}

/**
 * Describes one committed state of a database in the store.
 *
 * @internal
 */
export interface StoredRoot {
  /** Whether a node without a file can start from the root. */
  complete: boolean
  /**
   * Whether the root describes the file of a key change or of a compaction before that file takes the place of the
   * database. The replicas of a group start from such a root during a compaction, and every other node skips it.
   */
  replacement: boolean
  databaseId: string
  /**
   * The random identifier of the file whose pages the root describes. A key change and a compaction write a new file, so
   * they start another lineage. An absent page has the same content in two roots of one lineage only.
   */
  lineage: string
  term: bigint
  commitId: string
  sequence: bigint
  /** The position of the commit in the history of a replication group, or zero for a database without page commits. */
  order: bigint
  pageSize: number
  pages: number
  depth: number
  index: Buffer
  interiorCount: number
  interior: Buffer
  pieces: PieceRecord[]
  holds: PieceHold[]
}

/**
 * Describes one page or index block in the directory of a piece.
 *
 * @internal
 */
export interface DirectoryEntry {
  level: number
  number: number
  length: number
}

/**
 * Describes the writer of a piece and the layout of its last bytes.
 *
 * @internal
 */
export interface PieceTrailer {
  term: bigint
  writerId: string
  directoryCount: number
  rootLength: number
}

/**
 * Computes the last 32 bytes of a root from the bytes before them.
 *
 * @internal
 */
export type RootProof = (bytes: Uint8Array) => Buffer

/**
 * Lets a node read a root whose key it lacks, so that it can keep the pieces of that root in the store. A node uses the
 * fields of such a root for that purpose only, because no proof confirms them.
 *
 * @internal
 */
export const ANY_KEY = null

function corrupt(message: string): StorageError {
  return new StorageError(message, 'STORAGE_CORRUPT')
}

function bufferOver(bytes: Uint8Array): Buffer {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)
}

/**
 * Returns the page that holds SQLite's lock byte, which SQLite never writes.
 *
 * @param pageSize - The page size of the database.
 * @returns The page number.
 * @internal
 */
export function lockBytePage(pageSize: number): number {
  return LOCK_BYTE_OFFSET / pageSize + 1
}

/**
 * Returns the first 16 bytes of SHA-256 over an index block.
 *
 * @param block - The bytes of the block.
 * @returns The digest.
 * @internal
 */
export function blockDigest(block: Uint8Array): Buffer {
  return createHash('sha256').update(block).digest().subarray(0, DIGEST_BYTES)
}

/**
 * Returns the first 16 bytes of SHA-256 over a page number and the stored bytes of that page.
 *
 * @param page - The page number.
 * @param bytes - The stored bytes.
 * @returns The digest.
 * @internal
 */
export function pageDigest(page: number, bytes: Uint8Array): Buffer {
  const number = Buffer.alloc(4)
  number.writeUInt32BE(page)
  return createHash('sha256').update(number).update(bytes).digest().subarray(0, DIGEST_BYTES)
}

/**
 * Returns an index entry, which locates a page or a block in the store.
 *
 * @param piece - The piece that holds the bytes.
 * @param offset - The position of the first byte in the piece.
 * @param digest - The digest of the bytes.
 * @returns The 24 bytes of the entry.
 * @internal
 */
export function indexEntry(piece: number, offset: number, digest: Uint8Array): Buffer {
  const entry = Buffer.allocUnsafe(ENTRY_BYTES)
  entry.writeUInt32BE(piece, 0)
  entry.writeUInt32BE(offset, 4)
  entry.set(digest, 8)
  return entry
}

/**
 * Returns the number of blocks at one level of an index, or the number of pages at level zero.
 *
 * @param pages - The number of pages in the database.
 * @param level - The level, where 1 is the lowest one.
 * @returns The number of blocks.
 * @internal
 */
export function countAtLevel(pages: number, level: number): number {
  let count = pages
  for (let i = 0; i < level; i++) count = Math.ceil(count / ENTRIES_PER_BLOCK)
  return count
}

/**
 * Returns the number of index levels that a database needs.
 *
 * @param pages - The number of pages in the database.
 * @returns The depth of the index, which is zero for an empty database.
 * @internal
 */
export function indexDepth(pages: number): number {
  if (pages === 0) return 0
  let depth = 1
  while (countAtLevel(pages, depth) > 1) depth++
  return depth
}

/**
 * Returns the number of bytes in one index block.
 *
 * @param pages - The number of pages in the database.
 * @param level - The level of the block.
 * @param number - The position of the block in its level, counted from zero.
 * @returns The length of the block.
 * @internal
 */
export function blockLength(pages: number, level: number, number: number): number {
  const below = countAtLevel(pages, level - 1)
  return Math.max(0, Math.min(ENTRIES_PER_BLOCK, below - number * ENTRIES_PER_BLOCK)) * ENTRY_BYTES
}

/**
 * Returns the function that proves a root. An encrypted database proves its roots under a key that comes from the
 * database key, so only a holder of that key can write a root that Sirannon accepts.
 *
 * @param key - The 32-byte database key, or `null` for a plaintext database.
 * @returns The function that computes the proof.
 * @internal
 */
export function rootProof(key: Uint8Array | null): RootProof {
  if (key === null) return bytes => createHash('sha256').update(bytes).digest()
  const derived = Buffer.from(hkdfSync('sha256', key, Buffer.alloc(0), PROOF_KEY_INFO, PROOF_BYTES))
  return bytes => createHmac('sha256', derived).update(bytes).digest()
}

/**
 * Returns the length of a root, which a root needs to describe the piece that holds it.
 *
 * @param pieces - The number of pieces in the root.
 * @param holds - The number of holds in the root.
 * @returns The length in bytes, with the proof.
 * @internal
 */
export function rootLength(pieces: number, holds: number): number {
  return FIXED_ROOT_BYTES + 4 + pieces * PIECE_RECORD_BYTES + 4 + holds * HOLD_BYTES + PROOF_BYTES
}

/**
 * Returns the bytes of a root with its proof.
 *
 * @param root - The root to encode.
 * @param proof - The function that computes the proof.
 * @returns The encoded root.
 * @internal
 */
export function encodeRoot(root: StoredRoot, proof: RootProof): Buffer {
  const fixed = Buffer.alloc(FIXED_ROOT_BYTES)
  let at = fixed.writeUInt32BE(FORMAT_VERSION, 0)
  at = fixed.writeUInt32BE((root.complete ? COMPLETE : 0) | (root.replacement ? REPLACEMENT : 0), at)
  at += fixed.write(root.databaseId, at, 'hex')
  at += fixed.write(root.lineage, at, 'hex')
  at = fixed.writeBigInt64BE(root.term, at)
  at += fixed.write(root.commitId, at, 'hex')
  at = fixed.writeBigInt64BE(root.sequence, at)
  at = fixed.writeBigInt64BE(root.order, at)
  at = fixed.writeUInt32BE(root.pageSize, at)
  at = fixed.writeUInt32BE(root.pages, at)
  at = fixed.writeUInt32BE(root.depth, at)
  fixed.set(root.index, at)
  at = fixed.writeUInt32BE(root.interiorCount, at + ENTRY_BYTES)
  fixed.set(root.interior, at)

  const pieces = Buffer.alloc(4 + root.pieces.length * PIECE_RECORD_BYTES)
  at = pieces.writeUInt32BE(root.pieces.length, 0)
  for (const record of root.pieces) {
    at = pieces.writeUInt32BE(record.piece, at)
    at = pieces.writeUInt32BE(record.byteLength, at)
    at = pieces.writeUInt32BE(record.liveBytes, at)
  }
  const holds = Buffer.alloc(4 + root.holds.length * HOLD_BYTES)
  at = holds.writeUInt32BE(root.holds.length, 0)
  for (const hold of root.holds) {
    at += holds.write(hold.id, at, 'hex')
    at = holds.writeUInt32BE(hold.rootPiece, at)
    at = holds.writeBigInt64BE(BigInt(hold.expiresAt), at)
  }
  const body = Buffer.concat([fixed, pieces, holds])
  return Buffer.concat([body, proof(body)])
}

class RootReader {
  private at = 0

  constructor(private readonly bytes: Buffer) {}

  take(length: number): Buffer {
    if (this.at + length > this.bytes.length) throw corrupt('A root in the object store is shorter than its fields')
    this.at += length
    return this.bytes.subarray(this.at - length, this.at)
  }

  uint32(): number {
    return this.take(4).readUInt32BE()
  }

  int64(): bigint {
    return this.take(8).readBigInt64BE()
  }

  list<T>(read: () => T): T[] {
    const items: T[] = []
    for (let remaining = this.uint32(); remaining > 0; remaining--) items.push(read())
    return items
  }

  get finished(): boolean {
    return this.at === this.bytes.length
  }
}

/**
 * Checks the proof of a root and returns its fields.
 *
 * @param bytes - The encoded root.
 * @param proof - The function that computes the proof, or {@link ANY_KEY} to leave out the check.
 * @returns The root.
 * @throws A `StorageError` with `STORAGE_CORRUPT` when the proof or a field is wrong.
 * @internal
 */
export function decodeRoot(bytes: Uint8Array, proof: RootProof | typeof ANY_KEY): StoredRoot {
  const buffer = bufferOver(bytes)
  if (buffer.length <= PROOF_BYTES) throw corrupt('A root in the object store is shorter than its fields')
  const body = buffer.subarray(0, buffer.length - PROOF_BYTES)
  const reader = new RootReader(body)
  if (reader.uint32() !== FORMAT_VERSION) throw corrupt('The object store holds a root in an unknown format')
  if (proof !== ANY_KEY && !timingSafeEqual(proof(body), buffer.subarray(body.length))) {
    throw corrupt('A root in the object store fails its check, so it is damaged or comes from another key')
  }
  const flags = reader.uint32()
  const root: StoredRoot = {
    complete: (flags & COMPLETE) !== 0,
    replacement: (flags & REPLACEMENT) !== 0,
    databaseId: reader.take(ID_BYTES).toString('hex'),
    lineage: reader.take(ID_BYTES).toString('hex'),
    term: reader.int64(),
    commitId: reader.take(ID_BYTES).toString('hex'),
    sequence: reader.int64(),
    order: reader.int64(),
    pageSize: reader.uint32(),
    pages: reader.uint32(),
    depth: reader.uint32(),
    index: Buffer.from(reader.take(ENTRY_BYTES)),
    interiorCount: reader.uint32(),
    interior: Buffer.from(reader.take(ENTRY_BYTES)),
    pieces: reader.list(() => ({ piece: reader.uint32(), byteLength: reader.uint32(), liveBytes: reader.uint32() })),
    holds: reader.list(() => ({
      id: reader.take(ID_BYTES).toString('hex'),
      rootPiece: reader.uint32(),
      expiresAt: Number(reader.int64()),
    })),
  }
  const { pageSize, pages, depth } = root
  const validPageSize = pageSize >= 512 && pageSize <= 65_536 && (pageSize & (pageSize - 1)) === 0
  if (!reader.finished || depth !== indexDepth(pages) || (pages > 0 && !validPageSize)) {
    throw corrupt('A root in the object store has fields that contradict each other')
  }
  return root
}
