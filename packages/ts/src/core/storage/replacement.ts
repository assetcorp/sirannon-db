import type { SQLiteConnection } from '../driver/types.js'
import type { StorageError } from './errors.js'
import type { GroupRoot } from './group.js'

/**
 * How a key change or a compaction starts to replace a stored database.
 *
 * @internal
 */
export interface ReplacementRequest {
  /** Returns a copy of the key of the replacement, which the engine wipes. Omit it for a plaintext replacement. */
  encryptionKey?: () => Promise<Uint8Array>
  /**
   * Receives the writer at the commit that the source holds, while no other write can commit. Sirannon calls the
   * function again at a newer commit when it has to repeat the upload.
   */
  atCommit: (writer: SQLiteConnection) => Promise<void>
}

/**
 * A second stored file that takes the place of a stored database. The store receives its pages while the caller writes
 * them, so the local disk needs no room for a whole copy.
 *
 * @internal
 */
export interface StoredReplacement {
  /** The path of the replacement, which the caller attaches to the source. */
  readonly targetPath: string
  /** The failure that ends the uploads of the replacement, or `null` while they proceed. */
  readonly failure: StorageError | null
  /** Whether the replacement is the database of this node, which stays true after a failure of a later step. */
  readonly isInstalled: boolean
  /** Opens a connection to the database as the store holds it at one commit. */
  openSource(): Promise<SQLiteConnection>
  /** Deletes the source after its connection closes. */
  closeSource(): Promise<void>
  /**
   * Opens a connection to the replacement.
   *
   * @param walMode - Whether the replacement uses the write-ahead log, which a replication group needs to copy each
   * commit. The default is `false`.
   */
  openTarget(walMode?: boolean): Promise<SQLiteConnection>
  /**
   * Starts to upload the pages of the replacement. From this call on, a write to the replacement waits while too many
   * pages wait for their upload.
   */
  startUploads(): void
  /**
   * Ends the uploads of the replacement, so that the last writes to it wait for no request to the store. The database
   * uploads what remains after {@link StoredReplacement.install}.
   */
  stopUploads(): Promise<void>
  /**
   * Ends the uploads as {@link StoredReplacement.stopUploads} does, and uploads every page that waits. The caller copies
   * the write-ahead log of the replacement into its file first.
   *
   * @param target - The only connection to the replacement.
   */
  uploadRest(target: SQLiteConnection): Promise<void>
  /**
   * Uploads every page that waits, and stores a root of the replacement, from which the replicas of a group can start.
   * A node that opens the database skips that root until this node installs the replacement and uploads again. The caller
   * copies the write-ahead log of the replacement into its file first, and writes nothing to the replacement afterwards.
   *
   * @param target - The only connection to the replacement.
   * @returns The position of the root.
   */
  storeRoot(target: SQLiteConnection): Promise<GroupRoot>
  /**
   * Puts the replacement in the place of the database file. The caller closes every connection to both files first, and
   * opens the database again afterwards.
   */
  install(): Promise<void>
  /** Closes the files, and deletes the replacement unless it is the database of this node. */
  discard(): Promise<void>
  /** Fails the statements that wait for a page or for an upload, because the database closes. */
  interrupt(): void
}
