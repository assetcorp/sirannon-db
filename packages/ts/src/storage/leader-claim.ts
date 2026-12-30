import { setTimeout as delay } from 'node:timers/promises'
import { StorageError } from '../core/storage/errors.js'
import type { StorageLeader } from '../core/storage/group.js'
import { type StoredRoot, TRAILER_BYTES } from './format.js'
import { PieceTable } from './piece-table.js'
import { PieceTaken } from './piece-writer.js'
import type { RootAdoption } from './root-adoption.js'
import { claim, findRoot, readTrailer, withUnusedPieces } from './root-discovery.js'
import type { RootState } from './root-state.js'
import type { ListedPiece, StoreClient } from './store-client.js'

const CLAIM_TRIES = 5
const LONGEST_CLAIM_DELAY_MS = 200
const NEWEST_PIECES_TO_READ = 8

/**
 * What {@link claimDatabase} needs from the database that the new primary of a group uploads.
 *
 * @internal
 */
export interface LeaderClaim {
  client: StoreClient
  state: RootState
  adoption: RootAdoption
  leader: StorageLeader
  writerId: string
}

/**
 * Makes the primary of a group the only writer of its database in the store, so that the uploads of an earlier primary
 * fail. The newest root in the store becomes the base of the next upload when the primary has the commit of that root,
 * and otherwise the primary keeps the root that its pages on disk belong to.
 *
 * @param request - The database and the group.
 * @throws A `StorageError` with `STORAGE_CONFLICT` when other nodes take each index that the claim needs.
 * @internal
 */
export async function claimDatabase(request: LeaderClaim): Promise<void> {
  for (let attempt = 1; ; attempt++) {
    try {
      await claimOnce(request)
      return
    } catch (err) {
      if (!(err instanceof PieceTaken)) throw err
      if (attempt === CLAIM_TRIES) {
        throw new StorageError(
          `Other nodes write to '${request.client.name}' at the same time`,
          'STORAGE_CONFLICT',
          err,
        )
      }
      await delay(Math.random() * LONGEST_CLAIM_DELAY_MS * attempt)
    }
  }
}

async function claimOnce({ client, state, adoption, leader, writerId }: LeaderClaim): Promise<void> {
  const pieces = await client.list()
  const last = pieces.at(-1)
  if (last === undefined) {
    throw new StorageError(`The object store holds no piece of '${client.name}'`, 'STORAGE_CORRUPT')
  }
  const trailers = await Promise.all(pieces.slice(-NEWEST_PIECES_TO_READ).map(piece => readTrailer(client, piece)))
  const newest = trailers.at(-1)
  if (newest && newest.term === state.term && state.term >= leader.term && state.isOwnWriter(newest.writerId)) return

  const found = await findRoot(client, state.proof, pieces, root => root.complete)
  if (found !== null && found.piece > state.rootPiece && (await leader.contains(found.root))) {
    await adoption.take(found, lengthOf(found.piece, pieces))
  }
  adoption.releasePages()

  const highestTerm = trailers.reduce((highest, { term }) => (term > highest ? term : highest), state.term)
  const term = highestTerm < leader.term ? leader.term : highestTerm + 1n
  await state.record({ term })
  await state.reserve(writerId, last.index + 1)
  const root: StoredRoot = {
    ...state.root,
    term,
    holds: found?.root.holds ?? state.root.holds,
    pieces: withUnusedPieces(state.root, pieces),
  }
  const claimed = await claim(client, last.index + 1, root, writerId, state.proof)
  const table = new PieceTable(root.pieces)
  table.setLength(claimed.piece, claimed.bytes.length + TRAILER_BYTES)
  await state.advance(claimed, table, writerId)
}

function lengthOf(index: number, pieces: readonly ListedPiece[]): number {
  return pieces.find(piece => piece.index === index)?.byteLength ?? 0
}
