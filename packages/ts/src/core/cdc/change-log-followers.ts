import type { SQLiteConnection } from '../driver/types.js'
import { selectMaxAssignedChangeSeq, selectTableExists } from '../system-catalog/index.js'
import type { ChangeTracker } from './change-tracker.js'

/**
 * A change feed that reads a database's change log through a separate tracker, such as the server's feed for its
 * WebSocket subscriptions, and whose cursor a full copy of the database must move back to the end of the log that it
 * installs.
 *
 * @internal
 */
export interface ChangeLogFollower {
  /** The tracker whose cursor the feed polls from. */
  readonly tracker: ChangeTracker
  /** Stops the feed reading, and resolves once the read under way has finished. */
  pause(): Promise<void>
  /** Lets the feed read again. */
  resume(): void
}

/**
 * Moves a tracker's cursor back to the last change of the log that a full copy installed, when the cursor lies past
 * it, so that the tracker's subscribers receive every change after the installed one. A cursor at or before that
 * change stays, because the installed log holds the changes that the tracker has yet to poll.
 *
 * @param tracker - The tracker to move.
 * @param conn - A connection to the database that holds the installed log.
 * @internal
 */
export async function rewindToInstalledLog(tracker: ChangeTracker, conn: SQLiteConnection): Promise<void> {
  const table = tracker.changeLogTable
  const end = (await selectTableExists(conn, table)) ? await selectMaxAssignedChangeSeq(conn, table) : 0n
  if (end < tracker.cursor) await tracker.seekToLatest(conn)
}

/**
 * Holds the change feeds outside a database that follow its change log, so that a full copy can stop each of them
 * before it replaces the log, and move each cursor back to the end of the log that it installs.
 *
 * @internal
 */
export class ChangeLogFollowers {
  private readonly followers = new Set<ChangeLogFollower>()

  /**
   * Registers a feed.
   *
   * @param follower - The feed and its tracker.
   * @returns A function that removes the registration.
   */
  add(follower: ChangeLogFollower): () => void {
    this.followers.add(follower)
    return () => {
      this.followers.delete(follower)
    }
  }

  /** Stops every feed and waits for the reads under way. */
  async pause(): Promise<void> {
    for (const follower of [...this.followers]) await follower.pause()
  }

  /**
   * Moves every feed's cursor back to the end of the installed log, as {@link rewindToInstalledLog} does.
   *
   * @param conn - A connection to the database that holds the installed log.
   */
  async rewindToInstalledLog(conn: SQLiteConnection): Promise<void> {
    for (const follower of [...this.followers]) await rewindToInstalledLog(follower.tracker, conn)
  }

  /** Lets every feed read again. */
  resume(): void {
    for (const follower of [...this.followers]) follower.resume()
  }
}
