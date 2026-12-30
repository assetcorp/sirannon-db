import { open, readFile, rename, rm } from 'node:fs/promises'
import { dirname } from 'node:path'
import * as v from 'valibot'
import { StorageError } from '../core/storage/errors.js'

const VERSION = 1
const RESERVED_INDICES = 16
const hexId = v.pipe(v.string(), v.regex(/^[0-9a-f]{32}$/))
const pieceIndex = v.pipe(v.number(), v.safeInteger(), v.minValue(0))

const STATE = v.object({
  version: v.literal(VERSION),
  name: v.string(),
  databaseId: hexId,
  phase: v.picklist(['entering', 'active', 'leaving']),
  term: v.pipe(
    v.string(),
    v.regex(/^\d{1,19}$/),
    v.transform((text: string) => BigInt(text)),
  ),
  writers: v.array(v.object({ id: hexId, lastPiece: pieceIndex })),
  nextPiece: pieceIndex,
  rootPiece: v.nullable(pieceIndex),
  root: v.nullable(v.string()),
  needsNewEpoch: v.optional(v.boolean()),
})

/**
 * One open of a database on this node, which writes to the store under a separate identifier.
 *
 * @internal
 */
export interface LocalWriter {
  /** The writer ID in the pieces of the open. */
  id: string
  /** The highest index that the open can send a piece to. */
  lastPiece: number
}

/**
 * What a node records on disk about a stored database, next to the database file.
 *
 * @internal
 */
export interface LocalState {
  /** The name of the database in the store. */
  name: string
  /** The random identifier that the first writer gives the stored database. */
  databaseId: string
  /** Whether the database is moving into the mode, is in it, or is moving out of it. */
  phase: 'entering' | 'active' | 'leaving'
  /** The term of this writer. */
  term: bigint
  /** Every open on this node whose late requests can store a piece at the next index or after it. */
  writers: LocalWriter[]
  /** The first index that this node can write to. */
  nextPiece: number
  /** The piece that holds the root, or `null` before the first one. */
  rootPiece: number | null
  /** The encoded root that every absent page on disk belongs to, or `null` before the first one. */
  root: Buffer | null
  /** Whether this node starts from a root of another disk and has yet to replace the epoch of the change log. */
  needsNewEpoch?: boolean
}

/**
 * Returns the record of an open that can send pieces up to some indices after the next one. The disk holds these indices
 * before the first request to them, so that a later open recognises a request that arrives late.
 *
 * @param id - The writer ID of the open.
 * @param nextPiece - The next index that the open writes to.
 * @returns The record.
 * @internal
 */
export function reservedWriter(id: string, nextPiece: number): LocalWriter {
  return { id, lastPiece: nextPiece + RESERVED_INDICES }
}

/**
 * Returns the path of the file that records the state of a stored database.
 *
 * @param path - The path of the database file.
 * @returns The path of the state file.
 * @internal
 */
export function localStatePath(path: string): string {
  return `${path}-root`
}

function isMissing(err: unknown): boolean {
  return typeof err === 'object' && err !== null && (err as { code?: unknown }).code === 'ENOENT'
}

/**
 * Returns the recorded state of a stored database.
 *
 * @param path - The path of the database file.
 * @returns The state, or `null` when the node has none.
 * @throws A `StorageError` with `STORAGE_CORRUPT` when the file is damaged.
 * @internal
 */
export async function readLocalState(path: string): Promise<LocalState | null> {
  const text = await readLocalStateText(path)
  return text === null ? null : parseLocalState(path, text)
}

/**
 * Returns the text of the file that records the state of a stored database.
 *
 * @param path - The path of the database file.
 * @returns The text, or `null` when the node has no such file.
 * @internal
 */
export async function readLocalStateText(path: string): Promise<string | null> {
  try {
    return await readFile(localStatePath(path), 'utf8')
  } catch (err) {
    if (isMissing(err)) return null
    throw err
  }
}

/**
 * Returns the state that a state file describes.
 *
 * @param path - The path of the database file.
 * @param text - The text of the state file.
 * @returns The state.
 * @throws A `StorageError` with `STORAGE_CORRUPT` when the text is damaged.
 * @internal
 */
export function parseLocalState(path: string, text: string): LocalState {
  let parsed: unknown
  try {
    parsed = JSON.parse(text)
  } catch {
    parsed = undefined
  }
  const state = v.safeParse(STATE, parsed)
  if (!state.success) {
    throw new StorageError(`The file ${localStatePath(path)} is damaged`, 'STORAGE_CORRUPT')
  }
  const { version: _version, root, ...fields } = state.output
  return { ...fields, root: root === null ? null : Buffer.from(root, 'base64') }
}

/**
 * Makes the renames and the deletions in the directory of a file durable. Windows offers no such call, so there the
 * function does nothing.
 *
 * @param path - The path of a file in the directory.
 * @internal
 */
export async function syncDirectory(path: string): Promise<void> {
  if (process.platform === 'win32') return
  const directory = await open(dirname(path), 'r')
  try {
    await directory.sync()
  } finally {
    await directory.close()
  }
}

/**
 * Replaces the recorded state of a stored database in one step, and resolves once the disk holds it durably.
 *
 * @param path - The path of the database file.
 * @param state - The state to record.
 * @internal
 */
export async function writeLocalState(path: string, state: LocalState): Promise<void> {
  const target = localStatePath(path)
  const staged = `${target}-new`
  const file = await open(staged, 'w')
  try {
    await file.writeFile(
      JSON.stringify({
        version: VERSION,
        ...state,
        term: state.term.toString(),
        root: state.root === null ? null : state.root.toString('base64'),
      }),
    )
    await file.sync()
  } finally {
    await file.close()
  }
  await rename(staged, target)
  await syncDirectory(target)
}

/**
 * Deletes the recorded state of a database that leaves the mode.
 *
 * @param path - The path of the database file.
 * @internal
 */
export async function removeLocalState(path: string): Promise<void> {
  await rm(localStatePath(path), { force: true })
  await rm(`${localStatePath(path)}-new`, { force: true })
  await syncDirectory(path)
}
