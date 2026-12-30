import { randomBytes } from 'node:crypto'
import { open, rm } from 'node:fs/promises'
import type { SQLiteConnection } from '../core/driver/types.js'
import { StorageError } from '../core/storage/errors.js'
import { decodeRoot, type RootProof, type StoredRoot } from './format.js'
import {
  type LocalState,
  localStatePath,
  readLocalState,
  removeLocalState,
  reservedWriter,
  writeLocalState,
} from './local-state.js'
import { NATIVE_OPEN, type NativePages, type NativePagesConstructor, withNativeFailures } from './native-pages.js'
import type { BlockCache } from './page-index.js'
import { discardReplacement, finishReplacement } from './replacement-files.js'
import { createFirstRoot, emptyRoot, type FoundRoot, takeOverNewestRoot } from './root-discovery.js'
import { RootState } from './root-state.js'
import type { StoreClient } from './store-client.js'
import { holdsBytes, pageMapPath, retirePageMap, sizeOf } from './stored-paths.js'

const FIRST_TERM = 1n
const FILE_START_BYTES = 16
const TAKEOVER_TRIES = 3

/**
 * The settings with which {@link openStoredFiles} opens the files of a stored database.
 *
 * @internal
 */
export interface StoredFilesRequest {
  path: string
  client: StoreClient
  cache: BlockCache
  proof: RootProof
  writerId: string
  Native: NativePagesConstructor
  /** The native layer calls this when a statement waits for a page. */
  wake: () => void
  /** Opens the ordinary SQLite file at the path for writes. */
  openLocalFile: () => Promise<SQLiteConnection>
  /** Moves the copies of the other files that are under the key of a complete replacement. */
  moveStoreCopy: () => Promise<void>
}

/**
 * The path and the store of a database that moves into the store.
 *
 * @internal
 */
export type EntryRequest = Pick<StoredFilesRequest, 'path' | 'client' | 'proof' | 'writerId'>

/**
 * The files of a stored database, ready for connections.
 *
 * @internal
 */
export interface StoredFiles {
  native: NativePages
  state: RootState
}

function corrupt(message: string): StorageError {
  return new StorageError(message, 'STORAGE_CORRUPT')
}

/**
 * Prepares the files of a database for connections that fetch absent pages from the store. An ordinary file moves into
 * the store, a missing file starts from the newest root in the store, and the files of an earlier process open as they
 * are, without a request to the store.
 *
 * @param request - The paths, the store, and the functions that open the files.
 * @returns The native layer and the newest root.
 * @throws A `StorageError` with `STORAGE_CONFLICT` when both the disk and the store hold a database, and with
 * `STORAGE_CORRUPT` when a file next to the database is missing or damaged.
 * @internal
 */
export async function openStoredFiles(request: StoredFilesRequest): Promise<StoredFiles> {
  const { path, client } = request
  await finishReplacement(path, request.moveStoreCopy)
  await discardReplacement(path)
  const local = await readLocalState(path)
  const isStored = request.Native.isStored(path)
  if (local !== null && local.name !== client.name) {
    if (local.phase !== 'active' && !isStored) {
      await discardStorageFiles(path)
      return openWithoutState(request, false)
    }
    throw new StorageError(
      `The database at ${path} is stored under '${local.name}', so it cannot open under '${client.name}'`,
      'STORAGE_CONFLICT',
    )
  }
  const hasMap = (await sizeOf(pageMapPath(path))) !== null
  if (isStored && !hasMap) throw corrupt(`The database at ${path} needs the file ${pageMapPath(path)}`)
  if (local === null) return openWithoutState(request, hasMap)
  if (isStored) return openRecorded(request, local)
  if (local.phase === 'leaving') {
    await discardStorageFiles(path)
    return openWithoutState(request, false)
  }
  if (local.phase === 'entering') return enter(request, local)
  return openActive(request, local, hasMap)
}

/**
 * Deletes the page map and the recorded state next to an ordinary database file.
 *
 * @param path - The path of the database file.
 * @internal
 */
export async function discardStorageFiles(path: string): Promise<void> {
  await retirePageMap(path)
  await rm(pageMapPath(path), { force: true })
  await removeLocalState(path)
}

function bothHoldDatabase({ path, client }: EntryRequest): StorageError {
  return new StorageError(
    `Both ${path} and the object store hold a database under '${client.name}', and each one can hold writes that the other lacks. Open the file without the storage option, or choose another name`,
    'STORAGE_CONFLICT',
  )
}

function resumesEntry(local: LocalState | null, { client, proof }: EntryRequest): local is LocalState {
  if (local?.phase !== 'entering' || local.name !== client.name) return false
  if (local.root === null) return true
  try {
    return decodeRoot(local.root, proof).databaseId === local.databaseId
  } catch {
    return false
  }
}

/**
 * Records that an ordinary database file moves into the store, and stores its first root, so that
 * {@link openStoredFiles} needs no request to the store. The file stays as it is, and other connections can use it.
 *
 * @param request - The path and the store.
 * @throws A `StorageError` with `STORAGE_CONFLICT` when the store holds a database under the same name.
 * @internal
 */
export async function prepareEntry(request: EntryRequest): Promise<void> {
  const { path, client } = request
  const local = await readLocalState(path).catch(() => null)
  const pieces = await client.list()
  if (resumesEntry(local, request) && (local.root === null || pieces.some(({ index }) => index === local.rootPiece))) {
    await recordFirstRoot(request, local)
    return
  }
  if (pieces.length > 0) throw bothHoldDatabase(request)
  await discardStorageFiles(path)
  await recordFirstRoot(request, null)
}

function openNative(request: StoredFilesRequest, mode: number, pageSize = 0, pages = 0): Promise<NativePages> {
  const { Native, path, wake } = request
  return withNativeFailures(path, () => new Native(path, mode, pageSize, pages, wake))
}

function stateOf(request: StoredFilesRequest, local: LocalState): RootState {
  return new RootState(request.client, request.cache, request.path, request.proof, local)
}

async function openRecorded(request: StoredFilesRequest, local: LocalState): Promise<StoredFiles> {
  const state = stateOf(request, local)
  return { state, native: await openNative(request, NATIVE_OPEN.recorded) }
}

async function openFromRoot(request: StoredFilesRequest, local: LocalState): Promise<StoredFiles> {
  const { path } = request
  const state = stateOf(request, local)
  for (const suffix of ['-wal', '-shm']) await rm(`${path}${suffix}`, { force: true })
  const { pageSize, pages } = state.root
  if (pages > 0) return { state, native: await openNative(request, NATIVE_OPEN.root, pageSize, pages) }
  await rm(path, { force: true })
  return { state, native: await openNative(request, NATIVE_OPEN.empty) }
}

async function openActive(request: StoredFilesRequest, local: LocalState, hasMap: boolean): Promise<StoredFiles> {
  const { path } = request
  const state = stateOf(request, local)
  if (state.root.pages === 0 && hasMap) return { state, native: await openNative(request, NATIVE_OPEN.recorded) }
  if ((await holdsBytes(`${path}-wal`)) || !(await startsBlank(path))) {
    throw corrupt(`The files at ${path} differ from the stored database that ${path}-root describes`)
  }
  return openFromRoot(request, local)
}

async function startsBlank(path: string): Promise<boolean> {
  if (!(await holdsBytes(path))) return true
  const file = await open(path, 'r')
  try {
    const start = Buffer.alloc(FILE_START_BYTES)
    await file.read(start, 0, FILE_START_BYTES, 0)
    return start.every(byte => byte === 0)
  } finally {
    await file.close()
  }
}

async function openWithoutState(request: StoredFilesRequest, hasMap: boolean): Promise<StoredFiles> {
  const { path, client, writerId } = request
  if (hasMap) throw corrupt(`The database at ${path} needs the file ${localStatePath(path)}`)
  if ((await holdsBytes(path)) || (await holdsBytes(`${path}-wal`))) {
    const { pages } = await prepareLocalFile(request)
    if (pages > 0) {
      if ((await client.list()).length > 0) throw bothHoldDatabase(request)
      return enter(request, null)
    }
  }
  const found = await findOrCreate(request)
  const local = { ...activeState(client.name, found, writerId), needsNewEpoch: found.root.pages > 0 }
  await writeLocalState(path, local)
  return openFromRoot(request, local)
}

/**
 * Returns whether a database moves into the store or is in it, as the newest root of this node shows.
 *
 * @param root - The root, which describes every page of a database that is in the store.
 * @returns The phase.
 * @internal
 */
export function phaseFrom({ complete, replacement }: StoredRoot): 'active' | 'entering' {
  return complete || replacement ? 'active' : 'entering'
}

/**
 * Returns the state of a node that starts from a root in the store.
 *
 * @param name - The name of the database in the store.
 * @param found - The root.
 * @param writerId - The identifier of this writer.
 * @returns The state, whose phase is `'entering'` when the root describes an incomplete database.
 * @internal
 */
export function activeState(name: string, { piece, root, bytes }: FoundRoot, writerId: string): LocalState {
  return {
    name,
    databaseId: root.databaseId,
    phase: phaseFrom(root),
    term: root.term,
    writers: [reservedWriter(writerId, piece + 1)],
    nextPiece: piece + 1,
    rootPiece: piece,
    root: bytes,
  }
}

async function findOrCreate({ client, proof, writerId }: StoredFilesRequest): Promise<FoundRoot> {
  for (let attempt = 1; ; attempt++) {
    const found = await takeOverNewestRoot(client, proof, writerId)
    if (found !== null) return found
    try {
      const databaseId = randomBytes(16).toString('hex')
      return await createFirstRoot(client, proof, writerId, emptyRoot(databaseId, FIRST_TERM, true))
    } catch (err) {
      const isTaken = err instanceof StorageError && err.code === 'STORAGE_CONFLICT'
      if (!isTaken || attempt === TAKEOVER_TRIES) throw err
    }
  }
}

async function recordFirstRoot(request: EntryRequest, resumed: LocalState | null): Promise<LocalState> {
  const { path, client, proof, writerId } = request
  let local = resumed
  if (local === null) {
    local = {
      name: client.name,
      databaseId: randomBytes(16).toString('hex'),
      phase: 'entering',
      term: FIRST_TERM,
      writers: [reservedWriter(writerId, 0)],
      nextPiece: 0,
      rootPiece: null,
      root: null,
    }
    await writeLocalState(path, local)
  }
  if (local.root === null) {
    const first = await createFirstRoot(client, proof, writerId, emptyRoot(local.databaseId, local.term, false))
    local = activeState(client.name, first, writerId)
    await writeLocalState(path, local)
  }
  return local
}

async function enter(request: StoredFilesRequest, resumed: LocalState | null): Promise<StoredFiles> {
  const local = await recordFirstRoot(request, resumed)
  const state = stateOf(request, local)
  const { pageSize, pages } = await prepareLocalFile(request)
  if (pages === 0) return openFromRoot(request, local)
  return { state, native: await openNative(request, NATIVE_OPEN.localFile, pageSize, pages) }
}

async function numberFrom(conn: SQLiteConnection, sql: string): Promise<number> {
  const row = await (await conn.prepare(sql)).get<Record<string, number | bigint>>()
  return Number(row === undefined ? 0 : Object.values(row)[0])
}

async function prepareLocalFile({
  path,
  openLocalFile,
}: StoredFilesRequest): Promise<{ pageSize: number; pages: number }> {
  const conn = await openLocalFile()
  try {
    const pageSize = await numberFrom(conn, 'PRAGMA page_size')
    const pages = await numberFrom(conn, 'PRAGMA page_count')
    if ((await numberFrom(conn, 'PRAGMA wal_checkpoint(TRUNCATE)')) !== 0) {
      throw new StorageError(
        `Another connection reads ${path}, so the database cannot move into the object store`,
        'STORAGE_CONFLICT',
      )
    }
    return { pageSize, pages }
  } finally {
    await conn.close()
  }
}
