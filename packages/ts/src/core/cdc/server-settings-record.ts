import type { SQLiteConnection } from '../driver/types.js'
import {
  type StoredServerSettings,
  selectServerSettings,
  selectUnservedSince,
  upsertServerSettings,
  upsertUnservedSince,
} from '../system-catalog/index.js'
import {
  type ChangeRetentionOptions,
  DEFAULT_CHANGE_LOG_RETENTION_MS,
  DEFAULT_DEVICE_CURSOR_RETENTION_MS,
} from './device-retention.js'
import type { ChangeRetentionPolicy, ServerChangeRetention } from './server-retention.js'

const DEFAULT_SERVER_SETTINGS: StoredServerSettings = {
  cdcRetention: DEFAULT_CHANGE_LOG_RETENTION_MS,
  deviceCursorRetention: DEFAULT_DEVICE_CURSOR_RETENTION_MS,
  maxChangesHeldForDevice: 0,
  acceptsDeviceSync: false,
}

/**
 * Runs work inside a write transaction of the database.
 *
 * @internal
 */
export type RunInTransaction = (work: (tx: SQLiteConnection) => Promise<void>) => Promise<void>

/**
 * Keeps the change-log settings of the server that serves one database in the database file, so that a process that
 * opens the file without that server, such as the same application before its server starts, prunes by them too.
 *
 * A file whose server uses every default setting and accepts no pushes from devices holds no record, because a process
 * without a server applies the same settings to it.
 *
 * @internal
 */
export class ServerSettingsRecord {
  private stored: StoredServerSettings | null = null

  /**
   * @param servers - The servers of the registry that opened the database.
   * @param options - The retention settings that the database was opened with.
   */
  constructor(
    private readonly servers: ServerChangeRetention,
    private readonly options: ChangeRetentionOptions,
  ) {}

  /** Whether a server of this process has ever served the database, or the file holds the settings of one. */
  get known(): boolean {
    return this.servers.configured || this.stored !== null
  }

  /** Whether the file has yet to receive the settings of the server that this process started last. */
  get unsaved(): boolean {
    const { registered } = this.servers
    if (registered === null) return false
    const next = withDeviceSync(registered, this.stored)
    return !equal(next, this.stored ?? DEFAULT_SERVER_SETTINGS)
  }

  /** Returns the policy that applies to the database. */
  policy(): ChangeRetentionPolicy {
    return this.servers.resolve(this.options, this.stored)
  }

  /**
   * Reads the settings that the file holds.
   *
   * @param conn - The connection to read through.
   */
  async read(conn: SQLiteConnection): Promise<void> {
    this.stored = await selectServerSettings(conn)
  }

  /**
   * Stores the settings of the server in the file.
   *
   * @param transact - Runs the write, or returns without running it when the database cannot write now.
   * @returns Whether the file holds the settings.
   */
  async save(transact: RunInTransaction): Promise<boolean> {
    const { registered } = this.servers
    if (registered === null) return false
    const written: StoredServerSettings[] = []
    await transact(async tx => {
      const stored = await selectServerSettings(tx)
      const next = withDeviceSync(registered, stored)
      if (stored === null || !equal(next, stored)) await upsertServerSettings(tx, next)
      written.push(next)
    })
    const saved = written.at(-1)
    if (saved === undefined) return false
    this.stored = saved
    return true
  }
}

/**
 * Says whether a file that holds expired changes has gone without a server for longer than the default window, which
 * shows that no server is about to start with a longer one. The first call for a file stores the time and returns
 * `false`.
 *
 * @param read - Runs a read of the database.
 * @param transact - Runs the write that stores the time.
 * @returns Whether that time has passed.
 * @internal
 */
export async function goesUnserved(
  read: <T>(read: (conn: SQLiteConnection) => Promise<T>) => Promise<T>,
  transact: RunInTransaction,
): Promise<boolean> {
  const now = Date.now()
  const since = await read(selectUnservedSince)
  if (since !== null && since <= now) return now - since >= DEFAULT_CHANGE_LOG_RETENTION_MS
  await transact(tx => upsertUnservedSince(tx, now))
  return false
}

function withDeviceSync(settings: StoredServerSettings, stored: StoredServerSettings | null): StoredServerSettings {
  return { ...settings, acceptsDeviceSync: settings.acceptsDeviceSync || stored?.acceptsDeviceSync === true }
}

function equal(a: StoredServerSettings, b: StoredServerSettings): boolean {
  return (
    Object.is(a.cdcRetention, b.cdcRetention) &&
    Object.is(a.deviceCursorRetention, b.deviceCursorRetention) &&
    Object.is(a.maxChangesHeldForDevice, b.maxChangesHeldForDevice) &&
    a.acceptsDeviceSync === b.acceptsDeviceSync
  )
}
