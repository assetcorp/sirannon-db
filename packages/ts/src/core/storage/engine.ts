import type { DatabaseSnapshot } from '../backup/database-snapshot.js'
import type { KeptLog } from '../backup/kept-log.js'
import type { SQLiteConnection, SQLiteDriver } from '../driver/types.js'
import type { GroupCopy, GroupEntry, GroupRoot, StorageMember, UploadPlan } from './group.js'
import type { ReplacementRequest, StoredReplacement } from './replacement.js'
import type { StoredRestore, StoredRestoreRequest } from './restore.js'
import type { StorageHold, StorageLimits, StorageOptions, StorageStatus } from './types.js'

/**
 * What the storage engine needs from an open database.
 *
 * @internal
 */
export interface StorageHost {
  /**
   * Holds the writer for an operation that leaves the change log as it is.
   *
   * @param operation - Receives the writer.
   * @returns What `operation` returns.
   */
  withWriter<T>(operation: (writer: SQLiteConnection) => Promise<T>): Promise<T>
  /** Opens a separate reader, which the caller closes. */
  openReader(): Promise<SQLiteConnection>
  /**
   * Whether a continuous backup captures the write-ahead log, so that the uploads have to keep every frame in it until
   * the next capture.
   */
  readonly keepsLog: boolean
  /**
   * Registers a function that the database calls after each hold of the writer.
   *
   * @param listener - The function to call.
   * @returns A function that removes the registration.
   */
  onWrite(listener: () => void): () => void
}

/**
 * The settings with which {@link StorageEngine.open} opens a database.
 *
 * @internal
 */
export interface StoredDatabaseRequest {
  /** The identifier of the database, which is the default name in the store. */
  id: string
  /** The path of the database file. */
  path: string
  /** The storage options from the caller. */
  options: StorageOptions
  /** The driver that opens the database. */
  driver: SQLiteDriver
  /** Returns a copy of the key of an encrypted database, which the engine wipes. */
  encryptionKey?: () => Promise<Uint8Array>
  /**
   * Whether a replication group chooses the node that uploads the database, so that the uploads wait for that choice.
   */
  waitsForGroup?: boolean
  /**
   * Moves the copy of the database's store of rolled-back changes into place, where a key change leaves one. The engine
   * calls the function once the database is under the key of that copy.
   */
  moveStoreCopy: () => Promise<void>
}

/**
 * One database that the storage engine keeps in an object store.
 *
 * @internal
 */
export interface StoredDatabase {
  /** The absolute path of the database file, which the connections open. */
  readonly path: string
  /** The driver whose connections fetch absent pages from the store. */
  readonly driver: SQLiteDriver
  /** The database as a member of a replication group. */
  readonly member: StorageMember
  /** Returns a number that grows each time that uploaded pages leave the disk. */
  countRemovals(): number
  /**
   * Calls a function that replaces the epoch of the change log, when this node starts from the store without the files of
   * the node that writes to the database before it. The store can lack the last writes of that node. After a crash, the
   * next open calls the function again unless the disk records its success.
   *
   * @param renew - Commits the new epoch.
   */
  renewEpoch(renew: () => Promise<void>): Promise<void>
  /**
   * Starts the uploads of the database.
   *
   * @param host - The open database.
   */
  attach(host: StorageHost): void
  /**
   * Refuses a write when too many bytes wait for an upload, or when another node writes to the same database.
   *
   * @throws A `StorageError` with `STORAGE_PENDING_LIMIT` or `STORAGE_CONFLICT`.
   */
  admitWrite(): void
  /**
   * Resolves once the store holds every committed write, when the options ask for it, and at once otherwise.
   *
   * @param onPrimary - Whether the call fails on a replica, which otherwise confirms every write at once.
   */
  confirmWrite(onPrimary?: boolean): Promise<void>
  /** Keeps the frames of the write-ahead log until the continuous backup captures them. */
  readonly keptLog: KeptLog
  /**
   * Uploads every committed write, and opens the state that the store holds for a backup.
   *
   * @returns The whole database at the commit of that upload, which the caller releases.
   */
  openSnapshot(): Promise<DatabaseSnapshot>
  /** Uploads every committed write. */
  upload(): Promise<void>
  /**
   * Uploads every committed write, and keeps the pieces that hold that state in the store.
   *
   * @param expiresAt - The time at which the hold ends, in milliseconds since the epoch.
   * @returns The hold with its pieces.
   */
  hold(expiresAt: number): Promise<StorageHold>
  /**
   * Ends a hold.
   *
   * @param holdId - The identifier of the hold.
   */
  releaseHold(holdId: string): Promise<void>
  /**
   * Removes the uploaded pages that no statement uses from disk.
   *
   * @returns The number of bytes that the removal frees.
   */
  clearCache(): Promise<number>
  /** Returns how much of the database is in the store and how much is on disk. */
  status(): StorageStatus
  /**
   * Changes the limits and the schedule of the open database.
   *
   * @param options - The new options, with the same store and the same name.
   */
  change(options: StorageOptions): void
  /**
   * Fetches every absent page and keeps all pages on disk from then on, before the database leaves the store.
   *
   * @param cancelled - Returns `true` once the fetch has to stop.
   */
  fetchEveryPage(cancelled: () => boolean): Promise<void>
  /** Lets the database remove pages from disk again, after a move out of the store that stops. */
  cancelLeaving(): Promise<void>
  /**
   * Turns the files into one ordinary SQLite file and closes the database. The caller holds every page on disk, and
   * closes every connection first.
   */
  restoreFile(): Promise<void>
  /**
   * Uploads every committed write, and opens a second file that a key change or a compaction writes to while this one
   * serves the application.
   *
   * @param request - The key of the second file, and the function that starts to record later writes.
   * @returns The second file, with a view of this one at the commit of the upload.
   */
  startReplacement(request: ReplacementRequest): Promise<StoredReplacement>
  /**
   * Puts an ordinary database file in the place of the files and closes the database, whose connections the caller
   * closes first. The caller opens the database again afterwards.
   *
   * @param sourcePath - The path of the ordinary file, in the directory of the database.
   */
  replaceFile(sourcePath: string): Promise<void>
  /**
   * Returns whether the store lacks pieces of the state on disk while it holds a newer state of the same database, so
   * that this node can read only the pages on its disk.
   */
  isSuperseded(): Promise<boolean>
  /** Deletes the local files once the database closes. */
  discardOnClose(): void
  /**
   * Ends the uploads while the connections are open.
   *
   * @param skipsLastUpload - Whether to leave out the last upload that the options ask for.
   */
  finish(skipsLastUpload?: boolean): Promise<void>
  /**
   * Releases the files once every connection is closed.
   *
   * @returns The upload that the writes on disk need while the database is closed, or `null` when the store holds every
   * write and when this object continues to upload them.
   */
  close(): Promise<UploadPlan | null>
}

/**
 * A database that this process reads while another process writes to it.
 *
 * @internal
 */
export interface StorageReader {
  /** The absolute path of the database file, which the connections open. */
  readonly path: string
  /** The driver whose connections fetch absent pages from the store. */
  readonly driver: SQLiteDriver
  /** Whether the database is in object storage mode, which the other process can change at any time. */
  readonly isStored: boolean
  /**
   * Returns the bytes of the pages that this process fetches and keeps on disk, or `null` while the database is an
   * ordinary file.
   */
  status(): StorageStatus | null
  /**
   * Removes the pages that this process fetches from disk.
   *
   * @returns The number of bytes that the removal frees.
   */
  clearCache(): Promise<number>
  /** Releases the files once every connection is closed. */
  close(): Promise<void>
}

/**
 * Keeps the databases of one registry in object stores.
 *
 * @internal
 */
export interface StorageEngine {
  /**
   * Prepares a database file for connections that fetch its absent pages from the store.
   *
   * @param request - The settings of the database.
   * @returns The database.
   */
  open(request: StoredDatabaseRequest): Promise<StoredDatabase>
  /**
   * Prepares a database file for reads while another process writes to it. The call leaves the files unchanged.
   *
   * @param request - The settings of the database.
   * @returns The reader.
   * @throws A `StorageError` with `STORAGE_UNAVAILABLE` when the disk holds no database at the path.
   */
  openReader(request: StoredDatabaseRequest): Promise<StorageReader>
  /**
   * Sends every request that a move into the store needs before {@link StorageEngine.open}, so that the open of an
   * ordinary file needs none. The file and its connections stay as they are.
   *
   * @param request - The settings of the database.
   * @param group - The root from which a database of a replication group starts.
   * @throws A `StorageError` with `STORAGE_CONFLICT` when the store holds another database under the same name.
   */
  prepareMove(request: StoredDatabaseRequest, group?: GroupEntry): Promise<void>
  /**
   * Opens a copy of a replica's database from a root of the primary, next to the database file.
   *
   * @param request - The settings of the database.
   * @param root - The root.
   * @returns The copy, which the caller installs or discards.
   */
  openRootCopy(request: StoredDatabaseRequest, root: GroupRoot): Promise<GroupCopy>
  /**
   * Returns whether the disk holds the files of a stored database, and `false` for an ordinary SQLite file.
   *
   * @param path - The path of the database file.
   */
  holdsStoredFiles(path: string): Promise<boolean>
  /**
   * Returns whether the disk holds the ordinary file of a database whose move out of the store is complete, so that an
   * open with the storage option uses that file as it is.
   *
   * @param request - The settings of the database.
   */
  isOutOfStore(request: StoredDatabaseRequest): Promise<boolean>
  /**
   * Removes the uploaded pages of a closed database from disk.
   *
   * @param path - The path of the database file.
   * @returns The number of bytes that the removal frees.
   */
  clearCache(path: string): Promise<number>
  /**
   * Starts to rebuild a database from its backups in the store. The caller releases the files at the path first.
   *
   * @param request - The settings of the database, and the length of the full copy.
   * @returns The restore, which the caller publishes or discards.
   * @throws A `StorageError` with `STORAGE_CONFLICT` when the store holds a database under the same name that the
   * restore can keep.
   */
  startRestore(request: StoredRestoreRequest): Promise<StoredRestore>
  /**
   * Releases the files of a closed database, and leaves the pages that wait for an upload on disk.
   *
   * @param path - The path of the database file.
   */
  releaseFiles(path: string): Promise<void>
  /** Uploads the pages that wait in closed databases, then releases every file. */
  close(): Promise<void>
}

/**
 * Creates the storage engine of a registry, from the limits that the caller sets and the number of threads that its
 * writers share. The engine has a default for each.
 *
 * @internal
 */
export type StorageEngineFactory = (
  limits: StorageLimits | undefined,
  writerThreads: number | undefined,
) => Promise<StorageEngine>
