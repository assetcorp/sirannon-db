import { startChangeFeed } from '../core/cdc/change-feed.js'
import { ChangeTracker } from '../core/cdc/change-tracker.js'
import { UnreadableChangeError } from '../core/cdc/logged-row.js'
import type { ServerRetentionOptions } from '../core/cdc/server-retention.js'
import { SubscriptionManager } from '../core/cdc/subscription.js'
import type { Database } from '../core/database.js'
import type { SQLiteConnection } from '../core/driver/types.js'
import { SirannonError } from '../core/errors.js'
import type { Sirannon } from '../core/sirannon.js'
import { DeviceAckWriter } from './ws-ack-writer.js'

const MAX_CONSECUTIVE_POLL_FAILURES = 10

export function toChangeRetentionOptions(options?: {
  cdcRetentionMs?: number
  deviceCursorRetentionMs?: number
  maxChangesHeldForDevice?: number
  acceptDeviceSync?: boolean
}): ServerRetentionOptions {
  return {
    acceptsDeviceSync: options?.acceptDeviceSync === true,
    ...(options?.cdcRetentionMs === undefined ? {} : { cdcRetention: options.cdcRetentionMs }),
    ...(options?.deviceCursorRetentionMs === undefined
      ? {}
      : { deviceCursorRetention: options.deviceCursorRetentionMs }),
    ...(options?.maxChangesHeldForDevice === undefined
      ? {}
      : { maxChangesHeldForDevice: options.maxChangesHeldForDevice }),
  }
}

/**
 * The change feed that the server keeps for one database while a WebSocket subscription on it is open.
 *
 * @internal
 */
export interface CDCContext {
  /** Runs a read of the change log on a connection that leaves the writer free. */
  read: <T>(read: (conn: SQLiteConnection) => Promise<T>) => Promise<T>
  tracker: ChangeTracker
  manager: SubscriptionManager
  /** Stores device acknowledgements for this database in batches. */
  acks: DeviceAckWriter
  /** The interval at which a device stream checks a socket that holds unsent bytes, in milliseconds. */
  pollIntervalMs: number
  close: () => void
  epoch: string
}

interface DatabaseFeed {
  database: Database
  subscribing: number
  opening?: Promise<CDCContext>
  context?: CDCContext
}

export class CdcContextRegistry {
  private readonly sirannon: Sirannon
  private readonly removeRetention: () => void
  private readonly feeds = new Map<string, DatabaseFeed>()
  private closed = false

  constructor(
    sirannon: Sirannon,
    retention: ServerRetentionOptions = {},
    private readonly reconnectClients: (databaseId: string) => void = () => {},
  ) {
    this.sirannon = sirannon
    this.removeRetention = sirannon.serverRetention.register(retention)
  }

  async subscribe(database: Database, attach: (ctx: CDCContext) => Promise<void>): Promise<void> {
    this.assertOpen(database)
    let feed = this.feeds.get(database.id)
    if (feed?.database !== database) {
      feed?.context?.close()
      feed = { database, subscribing: 0 }
      this.feeds.set(database.id, feed)
    }

    feed.subscribing++
    try {
      feed.opening ??= this.createContext(feed)
      const ctx = await feed.opening
      this.assertOpen(database)
      await attach(ctx)
    } finally {
      feed.subscribing--
      this.maybeCleanup(database)
    }
  }

  get(database: Database): CDCContext | undefined {
    const feed = this.feeds.get(database.id)
    return feed?.database === database ? feed.context : undefined
  }

  maybeCleanup(database: Database): void {
    const feed = this.feeds.get(database.id)
    if (feed?.database !== database || feed.subscribing > 0 || (feed.context?.manager.size ?? 0) > 0) return
    this.closeDatabase(database.id)
  }

  closeDatabase(databaseId: string): void {
    this.feeds.get(databaseId)?.context?.close()
    this.feeds.delete(databaseId)
  }

  closeAll(): void {
    this.closed = true
    for (const id of this.feeds.keys()) this.closeDatabase(id)
    this.removeRetention()
  }

  private assertOpen(database: Database): void {
    if (this.closed) throw new SirannonError('WebSocket handler is shut down', 'HANDLER_CLOSED')
    if (database.closed) throw new SirannonError(`Database '${database.id}' is closed`, 'DATABASE_CLOSED')
  }

  private async createContext(entry: DatabaseFeed): Promise<CDCContext> {
    const { database } = entry
    const tracker = new ChangeTracker()
    const manager = new SubscriptionManager(this.sirannon.metrics?.observeDispatch(database.id))
    const read = <T>(fn: (conn: SQLiteConnection) => Promise<T>): Promise<T> => database.readChangeLog(fn)
    let readUpTo = (): bigint | null => tracker.cursor
    const releaseLog = await database.holdChangeLog(() => readUpTo())
    let epoch: string
    try {
      await read(conn => tracker.seekToLatest(conn))
      epoch = await database.changeLogEpoch()
      this.assertOpen(database)
    } catch (error) {
      releaseLog()
      throw error
    }

    const resyncSubscribers = (): void => {
      this.closeDatabase(database.id)
      this.reconnectClients(database.id)
    }
    const feed = startChangeFeed({
      tracker,
      manager,
      signal: database.changeSignal,
      intervalMs: database.cdcPollInterval,
      readChanges: () => database.pollChangeLog(tracker, resyncSubscribers),
      onChangesRead: () => database.noteChangeLogProgress(),
      onFailure: (error, consecutiveFailures) => {
        if (!(error instanceof UnreadableChangeError)) return consecutiveFailures < MAX_CONSECUTIVE_POLL_FAILURES
        resyncSubscribers()
        return false
      },
    })
    readUpTo = () => feed.position
    const releaseHold = database.holdFileConnection({
      release: () => feed.pause(),
      reopen: async () => {
        feed.resume()
      },
    })
    const stopFollowing = database.followChangeLog({
      tracker,
      pause: () => feed.pause(),
      resume: () => feed.resume(),
      resyncSubscribers,
    })
    entry.context = {
      read,
      tracker,
      manager,
      acks: new DeviceAckWriter(database, () => database.noteDeviceAcknowledgements()),
      pollIntervalMs: database.cdcPollInterval,
      close: () => {
        feed.stop()
        releaseLog()
        releaseHold()
        stopFollowing()
      },
      epoch,
    }
    return entry.context
  }
}
