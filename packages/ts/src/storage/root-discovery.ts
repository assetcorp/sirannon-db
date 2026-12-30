import { randomBytes } from 'node:crypto'
import { setTimeout as delay } from 'node:timers/promises'
import { StorageError } from '../core/storage/errors.js'
import {
  type ANY_KEY,
  DIRECTORY_ENTRY_BYTES,
  type DirectoryEntry,
  decodeRoot,
  ENTRY_BYTES,
  encodeRoot,
  type PieceTrailer,
  type RootProof,
  type StoredRoot,
  TRAILER_BYTES,
} from './format.js'
import { decodeDirectory, decodeTrailer, encodePieceEnd } from './piece-format.js'
import { type PieceAuthor, PieceTaken, storePiece } from './piece-writer.js'
import type { ListedPiece, StoreClient } from './store-client.js'
import { claimHold } from './writer-proof.js'

const TAIL_BYTES = 64 * 1024
const PARALLEL_TAILS = 8
const DISCOVERY_TRIES = 5
const LONGEST_CLAIM_DELAY_MS = 200

/**
 * A root in the store, with the piece that holds it and its encoded bytes.
 *
 * @internal
 */
export interface FoundRoot {
  piece: number
  root: StoredRoot
  bytes: Buffer
}

interface PieceTail {
  trailer: PieceTrailer
  bytes: Buffer
}

async function readTail(client: StoreClient, piece: ListedPiece): Promise<PieceTail> {
  if (piece.byteLength < TRAILER_BYTES) {
    throw new StorageError(
      `Piece ${piece.index} of '${client.name}' is too short to come from Sirannon's object storage mode`,
      'STORAGE_CORRUPT',
    )
  }
  const length = Math.min(piece.byteLength, TAIL_BYTES)
  const bytes = await client.readRange(piece.index, piece.byteLength - length, length)
  const trailer = decodeTrailer(bytes)
  const needed = trailer.rootLength + TRAILER_BYTES
  if (needed <= length) return { trailer, bytes }
  return { trailer, bytes: await client.readRange(piece.index, piece.byteLength - needed, needed) }
}

function rootOf(tail: PieceTail): Buffer | null {
  const { rootLength } = tail.trailer
  if (rootLength === 0) return null
  const end = tail.bytes.length - TRAILER_BYTES
  return Buffer.from(tail.bytes.subarray(end - rootLength, end))
}

/**
 * Returns the trailer of a piece.
 *
 * @param client - The client of the database.
 * @param piece - The piece from a listing.
 * @returns The trailer.
 * @internal
 */
export async function readTrailer(client: StoreClient, piece: ListedPiece): Promise<PieceTrailer> {
  return decodeTrailer(await client.readRange(piece.index, piece.byteLength - TRAILER_BYTES, TRAILER_BYTES))
}

/**
 * Returns the pages and blocks in a piece, each with the position of its first byte.
 *
 * @param client - The client of the database.
 * @param piece - The index and the length of the piece.
 * @returns The entries of the piece's directory.
 * @internal
 */
export async function readDirectory(
  client: StoreClient,
  piece: ListedPiece,
): Promise<(DirectoryEntry & { offset: number })[]> {
  const { directoryCount, rootLength } = await readTrailer(client, piece)
  const length = directoryCount * DIRECTORY_ENTRY_BYTES
  if (length === 0) return []
  const start = piece.byteLength - TRAILER_BYTES - rootLength - length
  let offset = 0
  return decodeDirectory(await client.readRange(piece.index, start, length)).map(entry => {
    const located = { ...entry, offset }
    offset += entry.length
    return located
  })
}

/**
 * Returns the root in a piece.
 *
 * @param client - The client of the database.
 * @param proof - The function that checks a root.
 * @param index - The index of the piece.
 * @returns The root.
 * @throws A `StorageError` with `STORAGE_CORRUPT` when the store lacks the piece or the piece holds no root.
 * @internal
 */
export async function findRootAt(client: StoreClient, proof: RootProof, index: number): Promise<FoundRoot> {
  const piece = (await client.list()).find(listed => listed.index === index)
  if (piece === undefined) throw noRoot(client, index)
  return readRoot(client, proof, piece)
}

function noRoot(client: StoreClient, index: number): StorageError {
  return new StorageError(`The object store holds no root in piece ${index} of '${client.name}'`, 'STORAGE_CORRUPT')
}

/**
 * Returns the root in a piece whose length the caller has, so that the read needs no listing.
 *
 * @param client - The client of the database.
 * @param proof - The function that checks a root, or {@link ANY_KEY} for a root under any key.
 * @param piece - The index and the length of the piece.
 * @returns The root.
 * @throws A `StorageError` with `STORAGE_CORRUPT` when the piece holds no root.
 * @internal
 */
export async function readRoot(
  client: StoreClient,
  proof: RootProof | typeof ANY_KEY,
  piece: ListedPiece,
): Promise<FoundRoot> {
  const bytes = rootOf(await readTail(client, piece))
  if (bytes === null) throw noRoot(client, piece.index)
  return { piece: piece.index, root: decodeRoot(bytes, proof), bytes }
}

/**
 * Finds the newest root that a caller accepts.
 *
 * @param client - The client of the database.
 * @param proof - The function that checks a root, or {@link ANY_KEY} for the roots under any key.
 * @param pieces - The pieces in the store, in the order of their index.
 * @param accepts - Returns whether the caller accepts a root, and receives the newest one first.
 * @returns The root, or `null` when the caller accepts none.
 * @internal
 */
export async function findRoot(
  client: StoreClient,
  proof: RootProof | typeof ANY_KEY,
  pieces: readonly ListedPiece[],
  accepts: (root: StoredRoot) => boolean,
): Promise<FoundRoot | null> {
  for (let end = pieces.length; end > 0; end -= PARALLEL_TAILS) {
    const group = pieces.slice(Math.max(0, end - PARALLEL_TAILS), end).reverse()
    const tails = await Promise.all(group.map(piece => readTail(client, piece)))
    for (const [i, tail] of tails.entries()) {
      const bytes = rootOf(tail)
      const piece = group[i]
      if (bytes === null || !piece) continue
      const root = decodeRoot(bytes, proof)
      if (accepts(root)) return { piece: piece.index, root, bytes }
    }
  }
  return null
}

/**
 * Finds the newest root that describes a complete database.
 *
 * @param client - The client of the database.
 * @param proof - The function that checks a root.
 * @param pieces - The pieces in the store, in the order of their index.
 * @returns The root, or `null` when the store holds none.
 * @throws A `StorageError` with `STORAGE_CONFLICT` when every root comes from a move into the mode that is under way.
 * @internal
 */
export async function findNewestRoot(
  client: StoreClient,
  proof: RootProof,
  pieces: readonly ListedPiece[],
): Promise<FoundRoot | null> {
  let incomplete = false
  const found = await findRoot(client, proof, pieces, root => {
    incomplete ||= !root.complete
    return root.complete
  })
  if (found === null && incomplete) {
    throw new StorageError(
      `Another node is moving '${client.name}' into the object store, so this node cannot open it until the move ends`,
      'STORAGE_CONFLICT',
    )
  }
  return found
}

/**
 * Returns the root of a database without a page.
 *
 * @param databaseId - The random identifier of the database.
 * @param term - The term of the writer.
 * @param complete - Whether the database is empty, and `false` before an upload of an existing database.
 * @returns The root.
 * @internal
 */
export function emptyRoot(databaseId: string, term: bigint, complete: boolean): StoredRoot {
  return {
    complete,
    replacement: false,
    databaseId,
    lineage: randomBytes(16).toString('hex'),
    term,
    commitId: randomBytes(16).toString('hex'),
    sequence: 0n,
    order: 0n,
    pageSize: 0,
    pages: 0,
    depth: 0,
    index: Buffer.alloc(ENTRY_BYTES),
    interiorCount: 0,
    interior: Buffer.alloc(ENTRY_BYTES),
    pieces: [],
    holds: [],
  }
}

/**
 * Stores a piece with only a root, which stops the uploads of every writer with a lower term.
 *
 * @param client - The client of the database.
 * @param piece - The index of the piece.
 * @param root - The root to store.
 * @param writerId - The identifier of this writer.
 * @param proof - The function that proves the root.
 * @returns The encoded root.
 * @throws A `PieceTaken` when the store holds another piece at that index.
 * @internal
 */
export async function claim(
  client: StoreClient,
  piece: number,
  root: StoredRoot,
  writerId: string,
  proof: RootProof,
): Promise<FoundRoot> {
  const author: PieceAuthor = { term: root.term, writerId }
  const bytes = encodeRoot(root, proof)
  await storePiece(client, piece, encodePieceEnd([], bytes, author.term, author.writerId))
  return { piece, root, bytes }
}

/**
 * Returns the pieces that a root refers to, with every other piece in the store as an unused one, so that a later upload
 * deletes what a stopped writer leaves.
 *
 * @param root - The root.
 * @param pieces - The pieces in the store.
 * @returns The records of the pieces in the order of their index.
 * @internal
 */
export function withUnusedPieces(root: StoredRoot, pieces: readonly ListedPiece[]): StoredRoot['pieces'] {
  const known = new Set(root.pieces.map(record => record.piece))
  const unused = pieces.filter(({ index }) => !known.has(index))
  return [...root.pieces, ...unused.map(({ index, byteLength }) => ({ piece: index, byteLength, liveBytes: 0 }))].sort(
    (a, b) => a.piece - b.piece,
  )
}

/**
 * Takes over the newest root of a database for a node that has none of its pages, under a term one higher than the
 * root's term.
 *
 * @param client - The client of the database.
 * @param proof - The function that checks and proves roots.
 * @param writerId - The identifier of this writer.
 * @returns The root under the new term, or `null` when the store holds no piece of the database.
 * @internal
 */
export async function takeOverNewestRoot(
  client: StoreClient,
  proof: RootProof,
  writerId: string,
): Promise<FoundRoot | null> {
  for (let attempt = 1; ; attempt++) {
    const pieces = await client.list()
    const last = pieces.at(-1)
    if (last === undefined) return null
    try {
      const found = await findNewestRoot(client, proof, pieces)
      if (found === null) {
        throw new StorageError(
          `The object store holds pieces of '${client.name}' without a root that describes them`,
          'STORAGE_CORRUPT',
        )
      }
      const next = last.index + 1
      const root = {
        ...found.root,
        term: found.root.term + 1n,
        pieces: withUnusedPieces(found.root, pieces),
        holds: [...found.root.holds.filter(({ expiresAt }) => expiresAt > Date.now()), claimHold(next)],
      }
      return await claim(client, next, root, writerId, proof)
    } catch (err) {
      const deletedMeanwhile = err instanceof StorageError && err.code === 'STORAGE_UNAVAILABLE'
      if (attempt === DISCOVERY_TRIES || !(err instanceof PieceTaken || deletedMeanwhile)) {
        if (!(err instanceof PieceTaken)) throw err
        throw new StorageError(`Other nodes are opening '${client.name}' at the same time`, 'STORAGE_CONFLICT', err)
      }
      await delay(Math.random() * LONGEST_CLAIM_DELAY_MS * attempt)
    }
  }
}

/**
 * Stores the first root of a database that the store lacks, or returns the one that an earlier call for the same database
 * stores.
 *
 * @param client - The client of the database.
 * @param proof - The function that checks and proves roots.
 * @param writerId - The identifier of this writer.
 * @param first - The root, which describes a database without a page.
 * @returns The root.
 * @throws A `StorageError` with `STORAGE_CONFLICT` when the store holds another database under the same name.
 * @internal
 */
export async function createFirstRoot(
  client: StoreClient,
  proof: RootProof,
  writerId: string,
  first: StoredRoot,
): Promise<FoundRoot> {
  try {
    return await claim(client, 0, first, writerId, proof)
  } catch (err) {
    if (!(err instanceof PieceTaken)) throw err
    const held = await findRootAt(client, proof, 0).catch(() => null)
    if (held?.root.databaseId === first.databaseId) return held
    throw new StorageError(`The object store holds another database under '${client.name}'`, 'STORAGE_CONFLICT', err)
  }
}
