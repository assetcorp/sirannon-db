import { CommitUnavailable, StorageError } from '../core/storage/errors.js'
import type { UploadPlan } from '../core/storage/group.js'
import type { UploadParts } from './upload-parts.js'

/**
 * Which node uploads the database. A database outside a group uploads alone, and one that opens for a replication group
 * waits until the group makes this node its primary or a replica. A replica follows the uploads of the primary, or
 * uploads under a separate name.
 *
 * @internal
 */
export type UploadRole = 'alone' | 'waiting' | 'primary' | 'follower' | 'separate replica'

/**
 * Checks that this node uploads the database.
 *
 * @param role - The role of this node.
 * @throws A `StorageError` with `STORAGE_UNSUPPORTED` on a replica that follows its primary, and a
 * {@link CommitUnavailable} before the group chooses its primary.
 * @internal
 */
export function assertUploads(role: UploadRole): void {
  if (role === 'follower') {
    throw new StorageError(
      'This node is a replica, so make the call on the primary of its group',
      'STORAGE_UNSUPPORTED',
    )
  }
  if (role === 'waiting') {
    throw new CommitUnavailable('The database waits for its replication group before it uploads')
  }
}

/**
 * Returns when the writes that wait on disk have to reach the store if the database closes.
 *
 * @param parts - The files and the store of the database.
 * @param role - The role of this node.
 * @returns The plan of a database with waiting writes, or `null` on a replica that follows its primary.
 * @internal
 */
export function planUpload({ state, shared, options }: UploadParts, role: UploadRole): UploadPlan | null {
  if (role === 'follower') return null
  const { uploadOnClose, uploadIntervalMs, store, requestTimeoutMs } = options()
  const canUpload = role !== 'waiting' && state.root.complete && !shared.failsRecently(store, requestTimeoutMs)
  return {
    beforeClose: uploadOnClose && canUpload,
    delayMs: uploadIntervalMs,
    onlyOnPrimary: role === 'primary' || role === 'waiting',
  }
}
