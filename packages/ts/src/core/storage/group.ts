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
 * The position of a root in the object store, which the primary of a replication group sends to the replicas. A root
 * describes the whole database at one commit.
 *
 * @public
 */
export interface GroupRoot {
  /** The index of the piece that holds the root. */
  piece: number
  /** The length of that piece. */
  byteLength: number
  /** The position of the root's commit in the history of the group. */
  order: bigint
  /** Identifies the root's commit. */
  commitId: string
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
  /** Leaves the uploads to the primary, whose roots this replica adopts. */
  follow(): void
  /** Ends the uploads of this node until the group chooses its primary. */
  wait(): void
  /**
   * Uploads under a name that no other node of the group uses.
   *
   * @param onReplica - Whether this node is a replica, whose uploads neither delay nor refuse a write of the primary.
   * @param leader - The history of the group, which shows whether an earlier root under the name belongs to it. Omit it
   * for a group that keeps no such history.
   */
  uploadAlone(onReplica: boolean, leader?: StorageLeader): void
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

/**
 * How a database of a replication group moves into the object store. The primary uses the newest root in the store, or
 * stores the first one at its newest commit, and a replica uses a root that the primary sends.
 *
 * @internal
 */
export type GroupEntry =
  | { leader: Pick<StorageLeader, 'term' | 'contains'>; commit: GroupCommit & { order: bigint } }
  | { root: GroupRoot }

/**
 * The object storage mode of one open database, as its replication group uses it.
 *
 * @internal
 */
export interface GroupStorage {
  /** The name of the database in the store, or `null` for a database without the storage option. */
  readonly storeName: string | null
  /** The stored database, or `null` while the local disk holds an ordinary database file. */
  readonly member: StorageMember | null
  /**
   * Moves an ordinary database file into the store. Reads and writes wait only while the connections open again.
   *
   * @param entry - The root to start from. Omit it for a group without page replication, whose nodes each store a
   * separate copy.
   */
  enter(entry?: GroupEntry): Promise<void>
  /**
   * Registers a function that the database calls when its member or its name in the store changes.
   *
   * @param listener - The function to call.
   * @returns A function that removes the registration.
   */
  onChange(listener: () => void): () => void
}
