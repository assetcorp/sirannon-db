import {
  type ChangeRetentionOptions,
  DEFAULT_CHANGE_LOG_RETENTION_MS,
  DEFAULT_DEVICE_CURSOR_RETENTION_MS,
  type DeviceRetentionPolicy,
} from './device-retention.js'

/**
 * Says how long a database's change log keeps a change, and how much of the log a device can hold back.
 *
 * @internal
 */
export interface ChangeRetentionPolicy extends DeviceRetentionPolicy {
  retentionMs: number
}

/**
 * Holds the retention settings of every server that serves one registry, which apply to each database that sets none.
 * When several servers serve the registry, the longest window and the highest limit apply, so that no server loses a
 * change that its settings keep.
 *
 * @internal
 */
export class ServerChangeRetention {
  private readonly servers = new Set<{ options: ChangeRetentionOptions }>()
  private readonly listeners = new Set<() => void>()

  /**
   * Adds the settings of one server.
   *
   * @param options - The server's settings, where a missing setting stands for its default.
   * @returns A function that removes the settings.
   */
  register(options: ChangeRetentionOptions): () => void {
    const entry = { options }
    this.servers.add(entry)
    this.notify()
    return () => {
      if (this.servers.delete(entry)) this.notify()
    }
  }

  /**
   * Registers a function to call after a server adds or removes its settings.
   *
   * @param listener - The function, which reads the new policy through {@link ServerChangeRetention.resolve}.
   * @returns A function that removes the registration.
   */
  onChange(listener: () => void): () => void {
    this.listeners.add(listener)
    return () => {
      this.listeners.delete(listener)
    }
  }

  /**
   * Returns the policy of one database.
   *
   * @param database - The settings that the database was opened with.
   * @returns Each of the database's settings, or the servers' setting where the database has none, or the default.
   */
  resolve(database: ChangeRetentionOptions): ChangeRetentionPolicy {
    const servers = [...this.servers].map(server => server.options)
    return {
      retentionMs:
        database.cdcRetention ??
        highest(
          servers.map(server => server.cdcRetention),
          DEFAULT_CHANGE_LOG_RETENTION_MS,
        ),
      cursorRetentionMs:
        database.deviceCursorRetention ??
        highest(
          servers.map(server => server.deviceCursorRetention),
          DEFAULT_DEVICE_CURSOR_RETENTION_MS,
        ),
      maxChangesHeldForDevice:
        database.maxChangesHeldForDevice ?? highestLimit(servers.map(server => server.maxChangesHeldForDevice ?? 0)),
    }
  }

  private notify(): void {
    for (const listener of [...this.listeners]) listener()
  }
}

function highest(settings: readonly (number | undefined)[], fallback: number): number {
  return settings.length === 0 ? fallback : Math.max(...settings.map(setting => setting ?? fallback))
}

function highestLimit(limits: readonly number[]): number {
  return limits.length === 0 || limits.some(limit => limit <= 0) ? 0 : Math.max(...limits)
}
