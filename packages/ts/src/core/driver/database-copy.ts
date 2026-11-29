/** Describes the progress after one step of a stepped database copy.
 * @public
 */
export interface DatabaseCopyStep {
  /** The total number of pages to copy. */
  totalPages: number
  /** The number of pages left to copy. */
  remainingPages: number
}

/** Describes the copy that Sirannon requests from a driver, and the number of pages in each step.
 * @public
 */
export interface DatabaseCopyRequest {
  /** The path of the copy's destination file. */
  destPath: string
  /** The number of pages that the driver copies in one step. */
  pagesPerStep: number
  /**
   * The driver calls this function after every step with that step's page
   * counts. The function returns the number of pages for the next step, which
   * a driver passes on when its runtime accepts a new count for each step. A
   * return of zero pauses the copy until the caller catches up.
   */
  onStep?: (step: DatabaseCopyStep) => number
  /**
   * The number of milliseconds without a step after which the caller stops
   * waiting for the copy. A driver that steps the copy on another thread waits
   * this long for that thread, so a longer timeout keeps a slow copy running.
   * Zero removes the limit.
   */
  stallTimeoutMs?: number
}
