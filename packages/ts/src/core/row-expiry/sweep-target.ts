import type { DatabaseWriteController } from '../database-writes.js'
import type { SQLiteConnection } from '../driver/types.js'
import { SirannonError } from '../errors.js'
import { SYNC_STATE_TABLE } from '../internal-tables.js'
import type { RegisteredReplicationEngines } from '../replication-engines.js'
import { selectExpiryRules } from '../system-catalog/expiry-rules-table.js'
import { selectTableExists } from '../system-catalog/sqlite-catalog.js'
import type { ExpirySweep, RowExpiry } from './types.js'

/**
 * Holds what a database gives its expiry sweeps.
 *
 * @internal
 */
export interface ExpirySweepDeps {
  databaseId: string
  rowExpiry: RowExpiry | undefined
  readOnly: boolean
  replicated: boolean
  read: <T>(read: (conn: SQLiteConnection) => Promise<T>) => Promise<T>
  writes: Pick<DatabaseWriteController, 'execute'>
  replicationEngines: RegisteredReplicationEngines
}

/**
 * Throws when a database holds expiry rules and the registry has no row expiry, since no process would then delete
 * the database's expired rows.
 *
 * @param conn - The writer connection.
 * @param rowExpiry - The registry's row expiry, or `undefined` without it.
 * @param databaseId - The database's ID, which the error carries.
 * @returns A promise that settles once the check passes.
 * @throws {@link SirannonError} with the code `ROW_EXPIRY_NOT_LOADED`.
 * @internal
 */
export async function assertRowExpiryLoaded(
  conn: SQLiteConnection,
  rowExpiry: RowExpiry | undefined,
  databaseId: string,
): Promise<void> {
  if (rowExpiry !== undefined || (await selectExpiryRules(conn)).length === 0) return
  throw new SirannonError(
    `The database '${databaseId}' holds expiry rules, and this registry has no rowExpiry, so this process would never delete its expired rows; pass rowExpiry() from '@delali/sirannon-db/row-expiry' to the Sirannon constructor`,
    'ROW_EXPIRY_NOT_LOADED',
  )
}

/**
 * Starts the expiry sweeps of a writable database whose registry has row expiry. A sweep deletes through the
 * replication engine when one is attached, which deletes only on the primary, and through the database's writes
 * otherwise. A database that waits for its replication engine, or that holds replication state from a group it has
 * joined, deletes nothing until an engine attaches.
 *
 * @param deps - What the database gives its sweeps.
 * @returns The handle that stops the sweeps, or `null` when the database never sweeps.
 * @internal
 */
export function startExpirySweep(deps: ExpirySweepDeps): ExpirySweep | null {
  if (deps.rowExpiry === undefined || deps.readOnly) return null
  return deps.rowExpiry.start({
    databaseId: deps.databaseId,
    readRules: () => deps.read(conn => selectExpiryRules(conn)),
    query: <T>(sql: string, params: readonly unknown[]) =>
      deps.read(async conn => (await conn.prepare(sql)).all<T>(...params)),
    deleteBatch: async (sql, params) => {
      const engines = deps.replicationEngines
      const sweep = engines.writes?.sweep
      if (sweep !== undefined) {
        const result = await sweep(sql, [...params])
        return result === null ? null : Number(result.changes)
      }
      if (engines.active || deps.replicated) return null
      if (await deps.read(conn => selectTableExists(conn, SYNC_STATE_TABLE))) return null
      return Number((await deps.writes.execute(sql, [...params])).changes)
    },
  })
}
