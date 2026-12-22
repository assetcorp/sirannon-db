import type { StoredServerSettings } from '../system-catalog/index.js'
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
  /** Whether a server accepts pushes from devices, which resolve against the column versions of deleted changes. */
  acceptsDeviceSync: boolean
}

/**
 * Holds the settings of one server that decide what the change logs of its databases keep.
 *
 * @internal
 */
export interface ServerRetentionOptions extends ChangeRetentionOptions {
  acceptsDeviceSync?: boolean
}

/**
 * Holds the retention settings of every server that serves one registry, which apply to each database that sets none.
 * When several servers serve the registry, the longest window and the highest limit apply, so that no server loses a
 * change that its settings keep. The settings of the last server to close go on applying, because the databases can
 * stay open until another server serves them.
 *
 * @internal
 */
export class ServerChangeRetention {
  private readonly servers = new Set<{ options: ServerRetentionOptions }>()
  private readonly listeners = new Set<() => void>()
  private lastClosed: ServerRetentionOptions | null = null
  private lastRegistered: StoredServerSettings | null = null

  /** Says whether a server serves the registry, or has served it. */
  get configured(): boolean {
    return this.lastRegistered !== null
  }

  /**
   * The settings that applied once the latest server started, or `null` before any server starts. They stay the same
   * while the servers close, so that a shutdown that closes the servers one by one leaves the settings of them all.
   */
  get registered(): StoredServerSettings | null {
    return this.lastRegistered
  }

  /**
   * Adds the settings of one server.
   *
   * @param options - The server's settings, where a missing setting stands for its default.
   * @returns A function that removes the settings once the server closes.
   */
  register(options: ServerRetentionOptions): () => void {
    const entry = { options }
    this.servers.add(entry)
    this.lastRegistered = combined([...this.servers].map(server => server.options))
    this.notify()
    return () => {
      if (!this.servers.delete(entry)) return
      this.lastClosed = options
      if (this.servers.size > 0) this.notify()
    }
  }

  /**
   * Registers a function to call after a server changes the settings that apply.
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
   * @param stored - The settings that the database file holds from a server of another process, or `null`.
   * @returns Each of the database's settings, or the setting of this registry's servers where the database has none, or
   * the stored setting where the registry has had no server, or the default.
   */
  resolve(database: ChangeRetentionOptions, stored: StoredServerSettings | null): ChangeRetentionPolicy {
    const applicable = this.applicableSettings()
    const settings = applicable.length === 0 && stored !== null ? stored : combined(applicable)
    return {
      retentionMs: database.cdcRetention ?? settings.cdcRetention,
      cursorRetentionMs: database.deviceCursorRetention ?? settings.deviceCursorRetention,
      maxChangesHeldForDevice: database.maxChangesHeldForDevice ?? settings.maxChangesHeldForDevice,
      acceptsDeviceSync: settings.acceptsDeviceSync,
    }
  }

  private applicableSettings(): ServerRetentionOptions[] {
    if (this.servers.size > 0) return [...this.servers].map(server => server.options)
    return this.lastClosed === null ? [] : [this.lastClosed]
  }

  private notify(): void {
    for (const listener of [...this.listeners]) listener()
  }
}

function combined(servers: readonly ServerRetentionOptions[]): StoredServerSettings {
  return {
    cdcRetention: highest(
      servers.map(server => server.cdcRetention),
      DEFAULT_CHANGE_LOG_RETENTION_MS,
    ),
    deviceCursorRetention: highest(
      servers.map(server => server.deviceCursorRetention),
      DEFAULT_DEVICE_CURSOR_RETENTION_MS,
    ),
    maxChangesHeldForDevice: highestLimit(servers.map(server => server.maxChangesHeldForDevice ?? 0)),
    acceptsDeviceSync: servers.some(server => server.acceptsDeviceSync === true),
  }
}

function highest(settings: readonly (number | undefined)[], fallback: number): number {
  return settings.length === 0 ? fallback : Math.max(...settings.map(setting => setting ?? fallback))
}

function highestLimit(limits: readonly number[]): number {
  return limits.length === 0 || limits.some(limit => limit <= 0) ? 0 : Math.max(...limits)
}
