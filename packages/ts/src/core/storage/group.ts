import type { SQLiteConnection } from '../driver/types.js'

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
 * When the writes that wait on the disk of this node have to reach the store if the database closes.
 *
 * @internal
 */
export interface UploadPlan {
  /** Whether to upload the writes before the database closes. */
  beforeClose: boolean
  /** The longest that a write waits for its upload, in milliseconds. */
  delayMs: number
  /** Whether another node uploads the same writes once it is the primary. */
  onlyOnPrimary: boolean
}

/**
 * One stored database in a replication group. Its primary uploads, and the replicas follow the roots of the primary.
 *
 * @internal
 */
export interface StorageMember {
  /** The upload that the waiting writes need after a close, or `null` when this node has none to upload. */
  readonly uploadPlan: UploadPlan | null
  /** The newest root that the pages on disk belong to. */
  readonly root: GroupRoot
  /** The piece with the oldest root that this node reads, for its pages or for a backup. */
  readonly oldestPieceInUse: number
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
  /**
   * Keeps the pieces of a root in the store, so that a new replica can start from that root. The primary takes the
   * newest root when the replica can start there, and uploads every committed write for a new root otherwise.
   *
   * @param start - The commits from which the replica can start.
   * @returns The root, which the caller releases, or `null` while the store holds no complete copy of the database and
   * while the replica can start from no root.
   */
  pinForReplica(start: ReplicaStart): Promise<PinnedGroupRoot | null>
}

/**
 * The commits from which a new replica can start, as the replication group of the primary knows them.
 *
 * @internal
 */
export interface ReplicaStart {
  /**
   * Returns whether a root holds every change of the group, and keeps each later commit for the replica from the call
   * on. The replica compares its changes with the root and records each change that the root lacks as rolled back, so a
   * root without a confirmed change is no start for it.
   *
   * @param root - The newest root.
   */
  startsAt(root: GroupRoot): boolean
  /**
   * Returns whether the group can confirm a commit without the replica. An upload waits for that confirmation, so
   * without it the replica needs another copy.
   */
  canConfirm(): boolean
  /**
   * Called at the commit of a new root, while no other write can commit. A later try of the same upload calls the
   * function again at a newer commit.
   */
  atCommit(): void
}

/**
 * A root whose pieces stay in the store until its release.
 *
 * @internal
 */
export interface PinnedGroupRoot {
  readonly root: GroupRoot
  /** Lets a later upload delete the pieces that no newer root uses. */
  release(): void
}

/**
 * A copy of the database that a replica opens from a root of the primary. The disk holds only the pages that the replica
 * reads.
 *
 * @internal
 */
export interface GroupCopy {
  /** The size of the whole database at that root. */
  readonly databaseBytes: number
  /** Opens a connection for reads, which the caller closes. */
  open(): Promise<SQLiteConnection>
  /** Puts the copy in the place of the database file. The caller closes every connection to both first. */
  install(): Promise<void>
  /** Closes the copy, and deletes it unless it is the database of this node. */
  discard(): Promise<void>
}

/**
 * How a database of a replication group moves into the object store. The primary uses the newest root in the store, or
 * stores the first one at its newest commit, and a replica uses a root that the primary sends. A node of a group without
 * page replication stores a separate copy under the database ID that belongs to the node, and `replacesCopy` lets it
 * replace the complete copy that it stores before the loss of its disk.
 *
 * @internal
 */
export type GroupEntry =
  | { leader: Pick<StorageLeader, 'term' | 'contains'>; commit: GroupCommit & { order: bigint } }
  | { root: GroupRoot }
  | { databaseId: string; replacesCopy: boolean }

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
   * The upload that the writes on disk need while the database is closed, or `null` when they need none. An open
   * database has a plan while a write waits, and a closed one has the plan that its close leaves.
   */
  readonly uploadPlan: UploadPlan | null
  /** A number that grows each time that uploaded pages leave the disk. */
  readonly removals: number
  /**
   * Reads from the database on a reader connection, so that a slow store delays no write of the group.
   *
   * @param work - The reads.
   * @returns `true` after the reads, and `false` while a key change or a compaction replaces the file.
   */
  read(work: (conn: SQLiteConnection) => Promise<void>): Promise<boolean>
  /**
   * Moves an ordinary database file into the store. Reads and writes wait only while the connections open again.
   *
   * @param entry - The root to start from, or the copy of this node. Omit it for a group without a coordinator, whose
   * nodes each store a separate copy.
   */
  enter(entry?: GroupEntry): Promise<void>
  /**
   * Opens a copy of the database from a root of the primary, next to the database file.
   *
   * @param root - The root.
   * @returns The copy, which the caller discards after it installs the copy or gives it up.
   */
  openCopy(root: GroupRoot): Promise<GroupCopy>
  /**
   * Puts a full copy from the primary in the place of a stored database, whose connections the caller closes first. The
   * pages of the copy leave the disk after the replica adopts a root that includes them.
   *
   * @param sourcePath - The path of the copy, which is an ordinary database file in the same directory.
   */
  replaceFile(sourcePath: string): Promise<void>
  /**
   * Returns whether a failure comes from a page that the store holds only in a newer state of the database. A replica
   * that is away for longer than its primary keeps the older pieces reads only the pages on its disk.
   *
   * @param error - The failure.
   */
  isSupersededAt(error: unknown): Promise<boolean>
  /**
   * Deletes the local files of a stored database when it closes, so that the replica can open as an empty database and
   * join the group again.
   */
  discardOnClose(): void
  /**
   * Registers a function that the database calls when its member or its name in the store changes.
   *
   * @param listener - The function to call.
   * @returns A function that removes the registration.
   */
  onChange(listener: () => void): () => void
}
