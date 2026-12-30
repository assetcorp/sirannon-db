import type { SQLiteConnection } from '../driver/types.js'
import { selectTableExists } from '../system-catalog/index.js'
import type { ChangeEvent } from '../types.js'
import type { ChangeTracker } from './change-tracker.js'
import { findCdcEpoch } from './epoch.js'
import { liesOutsideLog, missesChanges, readLogExtent } from './resume-check.js'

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
  /** Tells the feed's subscribers to read their data again, because they can hold or miss changes that differ from the installed log. */
  resyncSubscribers(): void
}

/**
 * Moves a tracker's cursor to the end of the log that a full copy installs, when the cursor is past that end or counts
 * the changes of another log, so that the tracker's subscribers receive every later change. Any other cursor stays,
 * because the tracker has yet to poll the changes above it.
 *
 * @param tracker - The tracker to move.
 * @param conn - A connection to the database that holds the installed log.
 * @param replacedEpoch - The epoch of the replaced database, or null when it stores none.
 * @returns True when the tracker's subscribers have to read their data again, by the rules that a subscriber's resume follows.
 * @internal
 */
export async function rewindToInstalledLog(
  tracker: ChangeTracker,
  conn: SQLiteConnection,
  replacedEpoch: string | null,
): Promise<boolean> {
  const { changeLogTable, subscribersNeedAfter } = tracker
  const cursor = subscribersNeedAfter ?? tracker.cursor
  const holdsLog = await selectTableExists(conn, changeLogTable)
  const extent = holdsLog ? await readLogExtent(conn, tracker) : { end: 0n, gaps: [] }
  const readsAnotherLog = replacedEpoch !== null || cursor > 0n
  const foreignEpoch = readsAnotherLog && (await findCdcEpoch(conn)) !== replacedEpoch
  const minSeq = holdsLog ? await tracker.getMinSeq(conn) : null
  if (foreignEpoch || extent.end < cursor) await tracker.seekToLatest(conn)
  const resyncs =
    subscribersNeedAfter === null ||
    foreignEpoch ||
    liesOutsideLog(cursor, extent) ||
    missesChanges(cursor, minSeq, extent.end, extent)
  if (resyncs) tracker.startSubscribersAfter(extent.end)
  return resyncs
}

/**
 * Polls a tracker on a node of a page group, where the primary can delete changes that this node has yet to poll. A
 * replica that is away for longer than the retention can install a change and its deletion together.
 *
 * @param tracker - The tracker to poll.
 * @param conn - The connection to read through.
 * @param onMissed - Called when the log lacks changes that the subscribers need, so that they have to read again.
 * @returns The changes that the log holds above the tracker's cursor.
 * @internal
 */
export async function pollPageGroupLog(
  tracker: ChangeTracker,
  conn: SQLiteConnection,
  onMissed: () => void,
): Promise<ChangeEvent[]> {
  const cursor = await tracker.readSubscribersNeedAfter(conn)
  const events = await tracker.poll(conn)
  const skipsNoSequence = events.at(-1)?.seq === cursor + BigInt(events.length)
  if (skipsNoSequence || !(await tracker.changeLogReady(conn))) return events
  const extent = await readLogExtent(conn, tracker)
  if (events[0]?.seq === cursor + 1n || extent.end <= cursor) return events
  if (!missesChanges(cursor, await tracker.getMinSeq(conn), extent.end, extent)) return events
  if (events.length === 0) await tracker.seekToLatest(conn)
  onMissed()
  return events
}

/**
 * Holds the change feeds outside a database that follow its change log, so that a full copy can stop each of them
 * before it replaces the log, and move each cursor back to the end of the log that it installs.
 *
 * @internal
 */
export class ChangeLogFollowers {
  private readonly followers = new Set<ChangeLogFollower>()
  private readonly resyncing = new Set<ChangeLogFollower>()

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
      this.resyncing.delete(follower)
    }
  }

  /** Stops every feed and waits for the reads under way. */
  async pause(): Promise<void> {
    for (const follower of [...this.followers]) await follower.pause()
  }

  /**
   * Moves every feed's cursor to the end of the installed log, as {@link rewindToInstalledLog} does.
   *
   * @param conn - A connection to the database that holds the installed log.
   * @param replacedEpoch - The epoch of the replaced database, or null when it stores none.
   */
  async rewindToInstalledLog(conn: SQLiteConnection, replacedEpoch: string | null): Promise<void> {
    for (const follower of [...this.followers]) {
      if (await rewindToInstalledLog(follower.tracker, conn, replacedEpoch)) this.resyncing.add(follower)
    }
  }

  /** Lets every feed read again, and tells the subscribers of each feed that needs it to read their data again. */
  resume(): void {
    for (const follower of [...this.followers]) follower.resume()
    const resyncing = [...this.resyncing]
    this.resyncing.clear()
    for (const follower of resyncing) follower.resyncSubscribers()
  }
}
