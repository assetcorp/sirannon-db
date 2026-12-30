import { StorageError } from '../core/storage/errors.js'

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
 * @throws A `StorageError` with `STORAGE_UNSUPPORTED` on a replica that follows its primary, and with
 * `STORAGE_UNAVAILABLE` before the group chooses its primary.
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
    throw new StorageError('The database waits for its replication group before it uploads', 'STORAGE_UNAVAILABLE')
  }
}
