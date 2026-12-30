import type { GroupRoot } from '../../core/storage/group.js'
import { ReplicationError } from '../../replication/errors.js'
import type { StorageRoot } from './generated/replication.js'

const COMMIT_ID = /^[0-9a-f]{32}$/

/**
 * Encodes the position of a root in the object store.
 *
 * @param root - The position.
 * @param groupId - The replication group.
 * @param primaryTerm - The term of the primary that stores the root.
 * @returns The message.
 * @internal
 */
export function toStorageRoot(root: GroupRoot, groupId: string, primaryTerm: bigint): StorageRoot {
  const { piece, byteLength, order, commitId } = root
  return { groupId, primaryTerm, piece: BigInt(piece), byteLength: BigInt(byteLength), order, commitId }
}

/**
 * Checks and decodes the position of a root in the object store.
 *
 * @param message - The message from the primary.
 * @returns The position.
 * @throws A `ReplicationError` when a field is outside its range.
 * @internal
 */
export function fromStorageRoot(message: StorageRoot): GroupRoot {
  const { order, commitId } = message
  const piece = toPieceIndex(message.piece)
  const byteLength = Number(message.byteLength)
  if (piece === undefined || !Number.isSafeInteger(byteLength) || byteLength < 1 || order < 1n)
    throw new ReplicationError('The position of the root in the object store is invalid')
  if (!COMMIT_ID.test(commitId)) throw new ReplicationError('The root in the object store has an invalid commit')
  return { piece, byteLength, order, commitId }
}

/**
 * Checks the index of a piece in the object store.
 *
 * @param value - The index from another node.
 * @returns The index, or `undefined` for an index outside the range.
 * @internal
 */
export function toPieceIndex(value: bigint): number | undefined {
  const piece = Number(value)
  return Number.isSafeInteger(piece) && piece >= 0 ? piece : undefined
}
