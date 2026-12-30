import { randomBytes } from 'node:crypto'
import { setTimeout as delay } from 'node:timers/promises'
import { StorageError } from '../core/storage/errors.js'
import { ANY_KEY, type PieceHold, type PieceTrailer, type RootProof } from './format.js'
import { reservedWriter } from './local-state.js'
import type { BlockCache } from './page-index.js'
import { PieceTaken } from './piece-writer.js'
import { RestoredState } from './restored-state.js'
import { claim, emptyRoot, findRoot, readTrailer } from './root-discovery.js'
import type { ListedPiece, StoreClient } from './store-client.js'
import { claimHold } from './writer-proof.js'

const PARALLEL_REQUESTS = 8
const CLAIM_TRIES = 5
const LONGEST_CLAIM_DELAY_MS = 200

/**
 * The term in every piece that a restore stores before it ends. Each writer of a database has a higher term, so it
 * deletes these pieces when a restore stops half-way.
 *
 * @internal
 */
export const UNPUBLISHED_TERM = 0n

/**
 * What a restore finds in the store under the name of its database, and the state that it writes to.
 *
 * @internal
 */
export interface RestoreClaim {
  state: RestoredState
  /** The index of the first piece of the restore. */
  firstPiece: number
  /** The term of the last writer of the database that the restore replaces, or zero when the store holds none. */
  newestTerm: bigint
  /** The holds on the pieces of the database that the restore replaces. */
  holds: PieceHold[]
}

/**
 * The settings of {@link claimRestore}.
 *
 * @internal
 */
export interface RestoreClaimRequest {
  /** The path that the restore writes the database to. */
  path: string
  client: StoreClient
  cache: BlockCache
  proof: RootProof
  writerId: string
  /** Whether the restore can replace a database that the store holds under the same name. */
  replacesExisting: boolean
  /** The writers of an earlier restore to the same path whose result is undecided, which this restore can replace. */
  undecidedWriters: readonly string[]
}

async function newestTrailerIn(client: StoreClient, pieces: readonly ListedPiece[]): Promise<PieceTrailer | null> {
  for (let end = pieces.length; end > 0; end -= PARALLEL_REQUESTS) {
    const group = pieces.slice(Math.max(0, end - PARALLEL_REQUESTS), end)
    const trailers = await Promise.all(group.map(piece => readTrailer(client, piece)))
    const newest = trailers.reverse().find(({ term }) => term !== UNPUBLISHED_TERM)
    if (newest !== undefined) return newest
  }
  return null
}

async function currentHolds(client: StoreClient, pieces: readonly ListedPiece[]): Promise<PieceHold[]> {
  try {
    const found = await findRoot(client, ANY_KEY, pieces, root => root.complete)
    return found?.root.holds.filter(({ expiresAt }) => expiresAt > Date.now()) ?? []
  } catch (err) {
    if (!(err instanceof StorageError) || err.code !== 'STORAGE_CORRUPT') throw err
    throw new StorageError(
      `The object store holds a damaged root under '${client.name}', so a restore cannot tell which pieces a hold keeps. Restore under another name`,
      'STORAGE_CORRUPT',
      err,
    )
  }
}

/**
 * Stores the first piece of a restore. An earlier database under the same name serves its nodes until the restore ends.
 *
 * @param request - The path, the store, and the settings.
 * @returns The state of the restored database.
 * @throws A `StorageError` with `STORAGE_CONFLICT` when the store holds a database under the same name that the restore
 * can keep, or when other nodes write to it at the same time.
 * @internal
 */
export async function claimRestore(request: RestoreClaimRequest): Promise<RestoreClaim> {
  const { path, client, cache, proof, writerId, replacesExisting, undecidedWriters } = request
  for (let attempt = 1; ; attempt++) {
    const pieces = await client.list()
    const newest = await newestTrailerIn(client, pieces)
    const newestTerm = newest?.term ?? UNPUBLISHED_TERM
    if (newest !== null && !replacesExisting && !undecidedWriters.includes(newest.writerId)) {
      throw new StorageError(
        `The object store holds a database under '${client.name}'. Set replaceExisting to replace it, or choose another name`,
        'STORAGE_CONFLICT',
      )
    }
    const holds = await currentHolds(client, pieces)
    const databaseId = randomBytes(16).toString('hex')
    const first = {
      ...emptyRoot(databaseId, UNPUBLISHED_TERM, false),
      pieces: pieces.map(({ index, byteLength }) => ({ piece: index, byteLength, liveBytes: 0 })),
    }
    const firstPiece = (pieces.at(-1)?.index ?? -1) + 1
    try {
      const { bytes } = await claim(client, firstPiece, first, writerId, proof)
      const state = new RestoredState(client, cache, path, proof, {
        name: client.name,
        databaseId,
        phase: 'entering',
        term: UNPUBLISHED_TERM,
        writers: [reservedWriter(writerId, firstPiece + 1)],
        nextPiece: firstPiece + 1,
        rootPiece: firstPiece,
        root: bytes,
      })
      return { state, firstPiece, newestTerm, holds: firstPiece === 0 ? holds : [...holds, claimHold(firstPiece)] }
    } catch (err) {
      if (!(err instanceof PieceTaken)) throw err
      if (attempt === CLAIM_TRIES) {
        throw new StorageError(`Other nodes write to '${client.name}' at the same time`, 'STORAGE_CONFLICT', err)
      }
      await delay(Math.random() * LONGEST_CLAIM_DELAY_MS * attempt)
    }
  }
}

/**
 * Deletes the pieces of a restore that stops. The first piece goes last, so that a node that opens the name meanwhile
 * finds a restore that is under way.
 *
 * @param client - The client of the database.
 * @param writerId - The identifier of the writer of the restore.
 * @param firstPiece - The index of the first piece of the restore.
 * @internal
 */
export async function deleteRestoredPieces(client: StoreClient, writerId: string, firstPiece: number): Promise<void> {
  const later = (await client.list()).filter(({ index }) => index >= firstPiece).reverse()
  for (let at = 0; at < later.length; at += PARALLEL_REQUESTS) {
    await Promise.all(
      later.slice(at, at + PARALLEL_REQUESTS).map(async piece => {
        if (piece.index === firstPiece) return
        const trailer = await readTrailer(client, piece)
        if (trailer.writerId === writerId) await client.remove(piece.index)
      }),
    )
  }
  await client.remove(firstPiece)
}
