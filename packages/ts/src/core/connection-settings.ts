import * as v from 'valibot'
import { defineDriver } from './driver/define.js'
import type { OpenOptions, SQLiteConnection, SQLiteDriver } from './driver/types.js'
import { SirannonError } from './errors.js'
import { protectConnection } from './protected-connection.js'
import type { DatabaseOptions } from './types.js'

const SQLITE_MAX_PAGES = 4_294_967_294
const SQLITE_INT_MAX = 2_147_483_647
const integer = (min: number) => v.pipe(v.number(), v.integer(), v.minValue(min), v.maxValue(SQLITE_INT_MAX))
const SETTINGS = v.strictObject({
  secureDelete: v.optional(v.union([v.boolean(), v.literal('fast')])),
  cacheSizeKiB: v.optional(integer(1)),
  busyTimeoutMs: v.optional(integer(0)),
})

export interface ConnectionPolicy {
  maxSizeBytes?: number
  readOnly?: boolean
  pragmas: Record<string, number>
}

/**
 * Validates the database settings before Sirannon opens the file.
 *
 * @param options - The settings on the database open call.
 * @returns A copy that each connection can apply, including on another thread.
 * @internal
 */
export function connectionPolicy(options?: DatabaseOptions): ConnectionPolicy | undefined {
  const size = options?.maxSizeBytes
  const settings = options?.connectionSettings
  if (size === undefined && settings === undefined) return undefined
  if (size !== undefined && (!Number.isSafeInteger(size) || size < 1)) {
    throw new SirannonError('maxSizeBytes must be a positive safe integer', 'INVALID_SIZE_LIMIT')
  }
  const parsed = v.safeParse(SETTINGS, settings === undefined ? {} : settings)
  if (!parsed.success || Array.isArray(settings))
    throw new SirannonError('Invalid SQLite connection settings', 'INVALID_CONNECTION_SETTINGS')
  const { secureDelete, cacheSizeKiB, busyTimeoutMs } = parsed.output
  const pragmas: Record<string, number> = {}
  if (secureDelete !== undefined) pragmas.secure_delete = secureDelete === 'fast' ? 2 : Number(secureDelete)
  if (cacheSizeKiB !== undefined) pragmas.cache_size = -cacheSizeKiB
  if (busyTimeoutMs !== undefined) pragmas.busy_timeout = busyTimeoutMs
  return { maxSizeBytes: size, readOnly: options?.readOnly, pragmas }
}

async function pragmaValue(conn: SQLiteConnection, sql: string): Promise<number> {
  const row = await (await conn.prepare(sql)).get<Record<string, unknown>>()
  const value = row && Object.values(row)[0]
  if ((typeof value !== 'bigint' && typeof value !== 'number') || !Number.isSafeInteger(Number(value))) {
    throw new SirannonError(`SQLite returned no integer for ${sql}`, 'INVALID_CONNECTION_SETTINGS')
  }
  return Number(value)
}

async function pageBudget(conn: SQLiteConnection, limit: number): Promise<{ count: number; pages: number }> {
  const count = await pragmaValue(conn, 'PRAGMA main.page_count')
  const pageSize = await pragmaValue(conn, 'PRAGMA main.page_size')
  if (pageSize < 1) throw new SirannonError('SQLite returned an invalid page size', 'INVALID_SIZE_LIMIT')
  return { count, pages: Math.min(SQLITE_MAX_PAGES, Math.floor(limit / pageSize)) }
}

function oversized(): SirannonError {
  return new SirannonError('The database exceeds maxSizeBytes', 'DATABASE_OVERSIZED')
}

async function openBeforeJournalSetup(
  driver: SQLiteDriver,
  path: string,
  options: OpenOptions | undefined,
  limit: number,
) {
  const deferred = { ...options, walMode: false }
  try {
    return await driver.open(path, deferred)
  } catch (error) {
    if (options?.readonly || error instanceof SirannonError) throw error
    const reader = await driver.open(path, { ...deferred, readonly: true }).catch(() => undefined)
    if (reader) {
      try {
        const { count, pages } = await pageBudget(reader, limit)
        if (count > pages) throw oversized()
      } finally {
        await reader.close()
      }
    }
    throw error
  }
}

/**
 * Opens a connection and applies its settings before any caller can use it.
 *
 * @param driver - The driver that opens the file.
 * @param path - The database path.
 * @param options - The driver options, including the key.
 * @param policy - The validated settings for the database.
 * @returns The configured connection.
 * @internal
 */
export async function openConfigured(
  driver: SQLiteDriver,
  path: string,
  options: OpenOptions | undefined,
  policy: ConnectionPolicy,
): Promise<SQLiteConnection> {
  const limit = policy.maxSizeBytes
  const conn =
    limit === undefined ? await driver.open(path, options) : await openBeforeJournalSetup(driver, path, options, limit)
  try {
    const managed = new Set(Object.keys(policy.pragmas))
    for (const [name, value] of Object.entries(policy.pragmas)) {
      await conn.exec(`PRAGMA ${name} = ${name === 'secure_delete' && value === 2 ? 'FAST' : value}`)
      if ((await pragmaValue(conn, `PRAGMA ${name}`)) !== value)
        throw new SirannonError(`SQLite refused the setting for ${name}`, 'INVALID_CONNECTION_SETTINGS')
    }
    if (limit !== undefined) {
      const { count, pages } = await pageBudget(conn, limit)
      if (count > pages && !options?.readonly) throw oversized()
      if (pages < 1 && count === 0 && !options?.readonly)
        throw new SirannonError('The size limit cannot hold one SQLite page', 'DATABASE_SIZE_LIMIT')
      const applied = await pragmaValue(conn, `PRAGMA main.max_page_count = ${Math.max(1, pages)}`)
      if (applied > pages && !options?.readonly) throw oversized()
      if (options?.walMode !== false && !options?.readonly) await conn.exec('PRAGMA journal_mode = WAL')
      managed.add('max_page_count')
      managed.add('page_size')
    }
    if (options?.readonly && limit !== undefined && (policy.readOnly || !driver.capabilities.multipleConnections)) {
      await conn.exec('PRAGMA query_only = ON')
      managed.add('query_only')
    }
    return protectConnection(conn, managed, limit)
  } catch (error) {
    await conn.close().catch(() => undefined)
    throw error
  }
}

/**
 * Returns a driver that configures every connection that it opens for a database.
 *
 * @param driver - The registry's driver.
 * @param policy - The validated database settings.
 * @returns The driver for this database.
 * @internal
 */
export function configuredDriver(driver: SQLiteDriver, policy: ConnectionPolicy): SQLiteDriver {
  return { ...defineDriver(driver), open: (path, options) => openConfigured(driver, path, options, policy) }
}
