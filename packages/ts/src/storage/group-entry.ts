import { randomBytes } from 'node:crypto'
import { rm } from 'node:fs/promises'
import { StorageError } from '../core/storage/errors.js'
import type { GroupEntry } from '../core/storage/group.js'
import { readLocalState, writeLocalState } from './local-state.js'
import type { NativePagesConstructor } from './native-pages.js'
import { activeState, discardStorageFiles, type EntryRequest } from './open-stored.js'
import { PieceTaken } from './piece-writer.js'
import { hasReplacement } from './replacement-files.js'
import {
  claim,
  createFirstRoot,
  emptyRoot,
  type FoundRoot,
  findRoot,
  readRoot,
  readTrailer,
  withUnusedPieces,
} from './root-discovery.js'
import type { ListedPiece } from './store-client.js'
import { holdsBytes, pageMapPath, retirePageMap } from './stored-paths.js'

const FIRST_TERM = 1n

/**
 * Records that the ordinary database file of a replication group moves into the store, so that a later open connects
 * the file to a root without a request to the store. The file stays as it is, and other connections can use it.
 *
 * @param request - The path and the store.
 * @param entry - The root to start from.
 * @throws A `StorageError` with `STORAGE_CONFLICT` when the store holds a database outside the history of the group.
 * @internal
 */
export async function prepareGroupEntry(request: EntryRequest, entry: GroupEntry): Promise<void> {
  const { path, client, writerId } = request
  const found = await firstRootOf(request, entry)
  await discardStorageFiles(path)
  await writeLocalState(path, { ...activeState(client.name, found, writerId), phase: 'entering' })
}

async function firstRootOf({ client, proof, writerId }: EntryRequest, entry: GroupEntry): Promise<FoundRoot> {
  if ('root' in entry) {
    const { piece, byteLength } = entry.root
    return readRoot(client, proof, { index: piece, byteLength })
  }
  const pieces = await client.list()
  if ('databaseId' in entry) return rootOfMember({ client, proof, writerId }, entry, pieces)
  const { leader, commit } = entry
  if (pieces.length === 0) {
    const empty = emptyRoot(randomBytes(16).toString('hex'), leader.term, false)
    return createFirstRoot(client, proof, writerId, { ...empty, ...commit })
  }
  const newest = await findRoot(client, proof, pieces, () => true)
  if (newest !== null && (await leader.contains(newest.root))) return newest
  throw new StorageError(
    `The object store holds a database under '${client.name}' that is outside the history of this replication group, so choose another name`,
    'STORAGE_CONFLICT',
  )
}

async function rootOfMember(
  { client, proof, writerId }: Omit<EntryRequest, 'path'>,
  { databaseId, replacesCopy }: Extract<GroupEntry, { databaseId: string }>,
  pieces: readonly ListedPiece[],
): Promise<FoundRoot> {
  const last = pieces.at(-1)
  if (last === undefined) return createFirstRoot(client, proof, writerId, emptyRoot(databaseId, FIRST_TERM, false))
  const newest = await findRoot(client, proof, pieces, () => true)
  if (newest?.root.databaseId !== databaseId) {
    throw new StorageError(
      `The object store holds another database under '${client.name}', so choose another name for this node`,
      'STORAGE_CONFLICT',
    )
  }
  if (!replacesCopy && (await findRoot(client, proof, pieces, root => root.complete)) !== null) {
    throw new StorageError(
      `The object store holds an earlier copy of this node under '${client.name}', and only an in-sync replica can replace it. Wait until this node is one, or choose another name`,
      'STORAGE_CONFLICT',
    )
  }
  const { term } = await readTrailer(client, last)
  const empty = emptyRoot(databaseId, term > newest.root.term ? term + 1n : newest.root.term + 1n, false)
  const root = { ...empty, pieces: withUnusedPieces(empty, pieces), holds: newest.root.holds }
  try {
    return await claim(client, last.index + 1, root, writerId, proof)
  } catch (err) {
    if (!(err instanceof PieceTaken)) throw err
    throw new StorageError(`Another node writes to '${client.name}' at the same time`, 'STORAGE_CONFLICT', err)
  }
}

/**
 * Returns whether the disk holds the files of a stored database, so that only the storage engine can open it.
 *
 * @param path - The path of the database file.
 * @param Native - The native layer.
 * @returns `false` for an ordinary SQLite file, for one whose move into the store is yet to change it, and for a path
 * without a database.
 * @internal
 */
export async function holdsStoredFiles(path: string, Native: NativePagesConstructor): Promise<boolean> {
  if (Native.isStored(path) || (await hasReplacement(path))) return true
  return (await readLocalState(path))?.phase === 'active'
}

/**
 * Returns whether the disk holds the ordinary file of a database whose move out of the store is complete, although a
 * crash keeps the recorded state next to the file. That file can hold later writes than the store, so every open uses
 * it. The call deletes the page map that such a crash can leave.
 *
 * @param path - The path of the database file.
 * @param name - The name of the database in the store.
 * @param Native - The native layer.
 * @returns `true` for such a file.
 * @internal
 */
export async function isOutOfStore(path: string, name: string, Native: NativePagesConstructor): Promise<boolean> {
  if (Native.isStored(path) || (await hasReplacement(path)) || !(await holdsBytes(path))) return false
  const local = await readLocalState(path)
  if (local?.phase !== 'leaving' || local.name !== name) return false
  await retirePageMap(path)
  await rm(pageMapPath(path), { force: true })
  return true
}
