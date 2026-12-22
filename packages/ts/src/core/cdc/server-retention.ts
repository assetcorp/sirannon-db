import type { StoredServerSettings } from '../system-catalog/index.js'
import {
  type ChangeRetentionOptions,
  DEFAULT_CHANGE_LOG_RETENTION_MS,
  DEFAULT_DEVICE_CURSOR_RETENTION_MS,
  type DeviceRetentionPolicy,
} from './device-retention.js'

const SERVERS_START_WITHIN_MS = 60_000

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
 * change that its settings keep. The settings go on applying while the servers close, whatever the order, until the
 * next server starts, because the databases can stay open until another server serves them.
 *
 * @internal
 */
export class ServerChangeRetention {
  private readonly servers = new Set<{ settings: StoredServerSettings }>()
  private readonly listeners = new Set<() => void>()
  private combined: StoredServerSettings | null = null
  private settlesAt = 0

  /** The settings that apply, or `null` before the first server of the registry starts. */
  get settings(): StoredServerSettings | null {
    return this.combined
  }

  /**
   * How long, in milliseconds, a further server of the application can take to start, which is a minute from the start
   * of the first one, and zero after that.
   */
  get settlesInMs(): number {
    return Math.max(0, this.settlesAt - performance.now())
  }

  /**
   * Adds the settings of one server.
   *
   * @param options - The server's settings, where a missing setting stands for its default.
   * @returns A function to call once the server closes, so that the settings of a later server replace them.
   */
  register(options: ServerRetentionOptions): () => void {
    const entry = { settings: withDefaults(options) }
    this.servers.add(entry)
    if (this.combined === null) this.settlesAt = performance.now() + SERVERS_START_WITHIN_MS
    this.combined = [...this.servers].map(server => server.settings).reduce(widest)
    for (const listener of [...this.listeners]) listener()
    return () => {
      this.servers.delete(entry)
    }
  }

  /**
   * Registers a function to call after a server changes the settings that apply.
   *
   * @param listener - The function, which reads the new settings through {@link ServerChangeRetention.settings}.
   * @returns A function that removes the registration.
   */
  onChange(listener: () => void): () => void {
    this.listeners.add(listener)
    return () => {
      this.listeners.delete(listener)
    }
  }
}

/**
 * Fills in the default of every setting that a server leaves out.
 *
 * @param options - The settings of the server.
 * @returns The settings, with every one of them set.
 * @internal
 */
export function withDefaults(options: ServerRetentionOptions): StoredServerSettings {
  return {
    cdcRetention: options.cdcRetention ?? DEFAULT_CHANGE_LOG_RETENTION_MS,
    deviceCursorRetention: options.deviceCursorRetention ?? DEFAULT_DEVICE_CURSOR_RETENTION_MS,
    maxChangesHeldForDevice: Math.max(0, options.maxChangesHeldForDevice ?? 0),
    acceptsDeviceSync: options.acceptsDeviceSync === true,
  }
}

/**
 * Combines the settings of two servers, so that the result keeps every change that either of them keeps.
 *
 * @param a - The settings of one server.
 * @param b - The settings of the other server.
 * @returns The longer windows and the higher limit, where a limit of zero or less counts as the highest.
 * @internal
 */
export function widest(a: StoredServerSettings, b: StoredServerSettings): StoredServerSettings {
  const unlimited = a.maxChangesHeldForDevice <= 0 || b.maxChangesHeldForDevice <= 0
  return {
    cdcRetention: Math.max(a.cdcRetention, b.cdcRetention),
    deviceCursorRetention: Math.max(a.deviceCursorRetention, b.deviceCursorRetention),
    maxChangesHeldForDevice: unlimited ? 0 : Math.max(a.maxChangesHeldForDevice, b.maxChangesHeldForDevice),
    acceptsDeviceSync: a.acceptsDeviceSync || b.acceptsDeviceSync,
  }
}
