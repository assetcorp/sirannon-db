/**
 * What a backup cycle needs from a database whose uploads to an object store also copy the write-ahead log into the
 * database file. The uploads keep every frame in the log until the cycle captures it.
 *
 * @internal
 */
export interface KeptLog {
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
