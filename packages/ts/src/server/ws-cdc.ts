import { type ChangeFeed, startChangeFeed } from '../core/cdc/change-feed.js'
import { pruneChangeLog } from '../core/cdc/change-log-prune.js'
import { ChangeTracker, DEFAULT_CHANGE_LOG_RETENTION_MS } from '../core/cdc/change-tracker.js'
import { type ChangeRetentionOptions, resolveDeviceRetentionPolicy } from '../core/cdc/device-retention.js'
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
}): ChangeRetentionOptions {
  return {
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
  private readonly retentionMs: number | undefined
  private readonly serverDeviceRetention: ChangeRetentionOptions
  private readonly feeds = new Map<string, DatabaseFeed>()
  private closed = false

  constructor(sirannon: Sirannon, serverRetention: ChangeRetentionOptions = {}) {
    this.sirannon = sirannon
    this.retentionMs = serverRetention.cdcRetention
    this.serverDeviceRetention = serverRetention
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
  }

  private assertOpen(database: Database): void {
    if (this.closed) throw new SirannonError('WebSocket handler is shut down', 'HANDLER_CLOSED')
    if (database.closed) throw new SirannonError(`Database '${database.id}' is closed`, 'DATABASE_CLOSED')
  }

  private async createContext(entry: DatabaseFeed): Promise<CDCContext> {
    const { database } = entry
    const retention = database.changeRetention.cdcRetention ?? this.retentionMs
    const deviceRetention = resolveDeviceRetentionPolicy(database.changeRetention, this.serverDeviceRetention)
    const retentionMs = retention ?? DEFAULT_CHANGE_LOG_RETENTION_MS
    const tracker = new ChangeTracker({ retention: retentionMs })
    const manager = new SubscriptionManager(this.sirannon.metrics?.observeDispatch(database.id))
    const read = <T>(fn: (conn: SQLiteConnection) => Promise<T>): Promise<T> => database.readChangeLog(fn)
    await read(conn => tracker.seekToLatest(conn))
    const epoch = await database.changeLogEpoch()
    this.assertOpen(database)

    const feed: ChangeFeed = startChangeFeed({
      tracker,
      manager,
      signal: database.changeSignal,
      intervalMs: database.cdcPollInterval,
      readChanges: () => read(conn => tracker.poll(conn)),
      prune: async () => {
        let next: number | null = null
        await database
          .runCdcMaintenance(async writer => {
            next = await pruneChangeLog(writer, tracker, deviceRetention, retentionMs)
          }, true)
          .catch(() => {
            feed.requestPrune()
          })
        return next
      },
      onFailure: (_error, consecutiveFailures) => consecutiveFailures < MAX_CONSECUTIVE_POLL_FAILURES,
    })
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
    })
    entry.context = {
      read,
      tracker,
      manager,
      acks: new DeviceAckWriter(database, () => feed.requestPrune()),
      pollIntervalMs: database.cdcPollInterval,
      close: () => {
        feed.stop()
        releaseHold()
        stopFollowing()
      },
      epoch,
    }
    return entry.context
  }
}
