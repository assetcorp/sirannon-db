import type { KeptLog } from './kept-log.js'

/**
 * What the backups of a database need while an object store holds its pages.
 *
 * @internal
 */
export interface StoredCopySource {
  /** Whether an object store holds the pages of the database at this time. */
  readonly isStored: boolean
  /** Keeps the frames of the write-ahead log until the backup cycle captures them. */
  readonly keptLog: KeptLog
  /**
   * Uploads every committed write, and opens the state that the store holds.
   *
   * @returns The whole database at the commit of that upload, which the caller releases.
   */
  openSnapshot(): Promise<DatabaseSnapshot>
}

/**
 * A whole database at one commit, from which a backup copies the bytes of the file while writes continue.
 *
 * @internal
 */
export interface DatabaseSnapshot {
  /** The size of one page, in bytes. */
  readonly pageSize: number
  /** The number of pages in the database. */
  readonly pageCount: number
  /** The time of the commit, in milliseconds since the epoch. */
  readonly takenAt: number
  /** Returns the bytes of the file from its first page to its last one, in parts that each hold whole pages. */
  read(): AsyncIterable<Uint8Array>
  /** Lets the store delete the bytes that only this snapshot uses. */
  release(): void
}
