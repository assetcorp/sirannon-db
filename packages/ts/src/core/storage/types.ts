import type { BackupDestination } from '../backup/destination.js'

/**
 * The object store that holds whole databases. It adds three calls to {@link BackupDestination}, so one client can
 * serve both backups and object storage mode. Any store with a conditional write can hold a database, such as a store
 * with an S3-compatible interface.
 *
 * @public
 */
export interface PageStore extends BackupDestination {
  /**
   * Stores one piece only where no piece exists at that name and index. Make it one atomic call to the store, such as
   * a write with `If-None-Match: *`, because Sirannon relies on it to detect a second machine that writes to the same
   * database.
   *
   * @param name - The name of the database in the store.
   * @param index - The position of the piece, counted from zero.
   * @param bytes - The bytes of the piece.
   * @returns `true` when this call stores the piece, and `false` when the store holds another piece there.
   */
  writePieceIfAbsent(name: string, index: number, bytes: Uint8Array): Promise<boolean>
  /**
   * Returns some of the bytes of one piece, such as through a request with a `Range` header.
   *
   * @param name - The name of the database in the store.
   * @param index - The position of the piece.
   * @param offset - The first byte to return.
   * @param length - The number of bytes to return.
   * @returns Exactly `length` bytes.
   */
  readPieceRange(name: string, index: number, offset: number, length: number): Promise<Uint8Array>
  /**
   * Deletes one piece, and resolves without an error when the store holds no piece there.
   *
   * @param name - The name of the database in the store.
   * @param index - The position of the piece.
   */
  deletePiece(name: string, index: number): Promise<void>
}

/**
 * Keeps a whole database in object storage and uses the local disk as a cache for the pages in use.
 *
 * @public
 */
export interface StorageOptions {
  /** The object store that holds the database. */
  store: PageStore
  /** The name of the database in the store, which defaults to the identifier that the database opens under. */
  name?: string
  /**
   * When a write returns. With `'disk'`, the default, it returns once the local disk holds the write durably, and the
   * upload follows. With `'store'`, it returns once the object store holds the write, which takes at least one request
   * to the store.
   */
  confirmWrites?: 'disk' | 'store'
  /** The most bytes of uploaded pages that Sirannon keeps on disk for this database, which default to 256 MiB. */
  cacheBytes?: number
  /**
   * The most bytes that can wait on disk for an upload, which default to 1 GiB. At this limit, a write fails with
   * `STORAGE_PENDING_LIMIT` until an upload frees space.
   */
  maxPendingBytes?: number
  /**
   * The number of waiting bytes at which Sirannon starts an upload before {@link StorageOptions.uploadIntervalMs}
   * passes. The default is half of {@link StorageOptions.maxPendingBytes}.
   */
  uploadPendingBytes?: number
  /** The longest that a write waits on disk before Sirannon starts its upload, in milliseconds. The default is 10,000. */
  uploadIntervalMs?: number
  /**
   * Whether a close uploads the waiting pages before it returns. The default is `true`. With `false`, the close leaves
   * them on disk, and the registry uploads them once {@link StorageOptions.uploadIntervalMs} passes.
   */
  uploadOnClose?: boolean
  /** The longest that one request to the store can take, in milliseconds. The default is 30,000. */
  requestTimeoutMs?: number
}

/**
 * Limits what all the databases in object storage mode use together in one registry.
 *
 * @public
 */
export interface StorageLimits {
  /** The most bytes of uploaded pages on disk for all databases, including closed ones, which default to 10 GiB. */
  cacheBytes?: number
  /** The most bytes that can wait on disk for an upload across all databases, which default to 10 GiB. */
  maxPendingBytes?: number
  /** The most requests to the store at one time. The default is 256. */
  parallelRequests?: number
  /**
   * The most threads that execute reads. A read holds its thread while Sirannon fetches a page, so the thread that
   * serves your connections is free for other work. The default is 16.
   */
  readThreads?: number
}

/**
 * The pieces in the object store that hold one committed state of a database. Sirannon keeps them until the hold ends,
 * so you can copy them to another name or to another store, and open the copy as a separate database.
 *
 * @public
 */
export interface StorageHold {
  /** The identifier with which you release the hold. */
  id: string
  /** The index of the piece that describes the state. Copy it after every other piece. */
  rootPiece: number
  /** The index and the length of every piece to copy, each under the same index. */
  pieces: { index: number; byteLength: number }[]
  /** The time at which the hold ends without a release, in milliseconds since the epoch. */
  expiresAt: number
}

/**
 * Describes how much of a database is in the store and how much is on disk.
 *
 * @public
 */
export interface StorageStatus {
  /** `'entering'` during the first upload, `'leaving'` while Sirannon copies every page back, and `'active'` otherwise. */
  state: 'entering' | 'active' | 'leaving'
  /** The index of the newest piece that describes a complete database, or `null` before the first one. */
  uploadedPiece: number | null
  /** The bytes on disk that the store lacks. */
  pendingBytes: number
  /** The disk space of the uploaded pages, which Sirannon counts in blocks of 64 KiB on Windows. */
  cachedBytes: number
  /**
   * The last failure of an upload or a fetch. The next successful upload clears it, and a successful fetch clears the
   * failure of a fetch.
   */
  lastError?: { code: string; message: string; at: number }
}
