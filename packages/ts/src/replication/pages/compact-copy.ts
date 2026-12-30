import type { GroupCopy } from '../../core/storage/group.js'
import type { PagePart, StorageRoot } from '../../transport/grpc/generated/replication.js'
import { fromStorageRoot } from '../../transport/grpc/storage-root-codec.js'
import { ReplicationError } from '../errors.js'
import { copyFromStore, type FullCopy } from './full-copy.js'
import type { PageGroup } from './group.js'
import { installFullCopy } from './install.js'

/**
 * Puts the compacted file of the primary in the place of a replica's database.
 *
 * @param group - The group of the replica.
 * @param copy - The compacted file at its last commit.
 * @param peer - The node ID of the primary.
 * @param part - The commit that ends the compaction.
 * @internal
 */
export async function installCompactedFile(
  group: PageGroup,
  copy: FullCopy,
  peer: string,
  part: PagePart,
): Promise<void> {
  const { history } = group.engine
  const request = history.copyRequestId
  if (!request || group.history.current?.sequence !== part.sequence)
    throw new ReplicationError('The replica cannot prove its live position')
  await installFullCopy(group, copy, request, { peer, term: part.primaryTerm }, true)
  group.replaced = false
  history.copyRequestId = request
}

/**
 * The compacted file of the primary as a replica opens it from the object store, before the primary replaces its
 * database.
 *
 * @internal
 */
export class StoredCompactCopy {
  private opened?: GroupCopy
  private copy?: FullCopy

  /**
   * @param group - The group of the replica.
   * @param id - The request of the compaction, which is the ID of its last commit too.
   * @param root - The root of the compacted file.
   */
  constructor(
    private readonly group: PageGroup,
    readonly id: string,
    private readonly root: StorageRoot,
  ) {}

  /**
   * Opens the file, and checks that it belongs to the group and ends at the last commit of the compaction.
   *
   * @param part - The message with the root.
   * @param epoch - Ends the call when the primary changes.
   */
  async receive(part: PagePart, epoch: Int32Array): Promise<void> {
    const { group, id } = this
    if (this.opened || part.requestId !== id || part.commitId !== id || part.data.length > 0)
      throw new ReplicationError('Unexpected root of a compacted file')
    this.opened = await group.engine.database.groupStorage.openCopy(fromStorageRoot(this.root))
    this.copy = await copyFromStore(group, this.opened, part)
    if (epoch !== group.epoch) throw new ReplicationError('The private copy expired')
  }

  /**
   * Puts the file in the place of the replica's database.
   *
   * @param peer - The node ID of the primary.
   * @param part - The commit that ends the compaction.
   */
  async install(peer: string, part: PagePart): Promise<void> {
    if (!this.copy || part.commitId !== this.id)
      throw new ReplicationError('The compacted file lacks the preceding commit')
    await installCompactedFile(this.group, this.copy, peer, part)
  }

  /** Closes the file, and deletes it unless it is the database of the replica. */
  async remove(): Promise<void> {
    await this.opened?.discard()
  }
}
