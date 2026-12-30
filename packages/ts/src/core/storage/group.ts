/**
 * A commit in the history of a replication group.
 *
 * @internal
 */
export interface GroupCommit {
  commitId: string
  sequence: bigint
}

/**
 * The position of a root in the object store, which the primary of a group sends to the replicas.
 *
 * @internal
 */
export interface GroupRoot {
  /** The index of the piece that holds the root. */
  piece: number
  /** The length of that piece. */
  byteLength: number
  /** The position of the root's commit in the history of the group. */
  order: bigint
}

/**
 * What the storage engine needs from the replication group while this node is its primary.
 *
 * @internal
 */
export interface StorageLeader {
  /** The primary term of this node. */
  readonly term: bigint
  /** Notes the newest commit of the group while the caller holds the writer. */
  noteCommit(): void
  /**
   * Confirms that this node is the primary, and waits until every in-sync member has a commit, so that the next primary
   * has every commit that a root in the store describes.
   *
   * @param commit - The commit of the next root, or nothing before an upload starts.
   */
  authorize(commit?: GroupCommit): Promise<void>
  /**
   * Returns whether the history of this node has a commit.
   *
   * @param commit - The commit of a root in the store.
   */
  contains(commit: GroupCommit): Promise<boolean>
  /**
   * Returns the oldest piece whose root a replica uses, or `null` while a replica has yet to report one. The uploads
   * keep every piece that this root uses. For a group without such a replica, the function returns
   * `Number.MAX_SAFE_INTEGER`.
   */
  oldestRootInUse(): number | null
  /**
   * Sends a new root to the replicas.
   *
   * @param root - The root.
   */
  announce(root: GroupRoot): void
}

/**
 * One stored database in a replication group. Its primary uploads, and the replicas follow the roots of the primary.
 *
 * @internal
 */
export interface StorageMember {
  /** The newest root that the pages on disk belong to. */
  readonly root: GroupRoot
  /**
   * Makes this node the only writer of the database in the store, and starts its uploads.
   *
   * @param leader - The group.
   */
  lead(leader: StorageLeader): void
  /** Ends the uploads of this node, and resolves once none is under way. */
  follow(): Promise<void>
  /** Uploads without a group, for a database whose replicas have separate names in the store. */
  uploadAlone(): void
  /**
   * Makes a root of the primary the newest one of this replica, so that the pages in it can leave the disk.
   *
   * @param root - The root.
   * @returns `false` while this replica lacks the commit of the root.
   */
  adopt(root: GroupRoot): Promise<boolean>
  /** Deletes the pieces that no root in use refers to, after a replica adopts a newer root. */
  removeUnusedPieces(): void
}
