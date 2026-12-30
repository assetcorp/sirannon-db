/**
 * What a backup cycle needs from a database whose uploads to an object store also copy the write-ahead log into the
 * database file. The uploads keep every frame in the log until the cycle captures it.
 *
 * @internal
 */
export interface KeptLog {
  /** Whether an object store holds the database, so uploads can copy the log into the file between two captures. */
  readonly isStored: boolean
  /** Whether SQLite can empty the log, which needs a database file that no upload reads. */
  readonly isFree: boolean
  /** Resolves once SQLite can empty the log, or after a time limit. */
  untilFree(): Promise<void>
  /**
   * Confirms that the log holds every frame that follows the last capture.
   *
   * @throws A `SirannonError` with `BACKUP_LOG_REWOUND` when the log can lack a frame.
   */
  confirm(): Promise<void>
  /** Lets SQLite empty the log. The caller holds a copy of every frame or gives up its chain first. */
  release(): Promise<void>
}

/**
 * Returns the log of a database that can move in and out of an object store while it is open.
 *
 * @param current - Returns the log while the database is in the store, and `undefined` for an ordinary database.
 * @returns A log that passes each call to the current one, and that SQLite can always empty for an ordinary database.
 * @internal
 */
export function movingKeptLog(current: () => KeptLog | undefined): KeptLog {
  return {
    get isStored() {
      return current()?.isStored ?? false
    },
    get isFree() {
      return current()?.isFree ?? true
    },
    untilFree: async () => current()?.untilFree(),
    confirm: async () => current()?.confirm(),
    release: async () => current()?.release(),
  }
}
