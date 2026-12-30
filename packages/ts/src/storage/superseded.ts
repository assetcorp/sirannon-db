import type { RootProof, StoredRoot } from './format.js'
import { findNewestRoot } from './root-discovery.js'
import type { StoreClient } from './store-client.js'

/**
 * Returns whether the store lacks a piece that a root uses, while it holds a newer root of the same database. A replica
 * that is away for longer than its primary keeps the older pieces finds its root in this state, and can read only the
 * pages that are on its disk.
 *
 * @param client - The client of the database.
 * @param proof - The function that checks a root.
 * @param local - The root, and the piece that holds it.
 * @returns `true` when another root has to take the place of this one.
 * @internal
 */
export async function isSuperseded(
  client: StoreClient,
  proof: RootProof,
  local: { root: StoredRoot; rootPiece: number },
): Promise<boolean> {
  const { root, rootPiece } = local
  const pieces = await client.list()
  const present = new Set(pieces.map(({ index }) => index))
  if (root.pieces.every(({ piece, liveBytes }) => liveBytes === 0 || present.has(piece))) return false
  const newest = await findNewestRoot(client, proof, pieces)
  return newest !== null && newest.piece > rootPiece && newest.root.databaseId === root.databaseId
}
