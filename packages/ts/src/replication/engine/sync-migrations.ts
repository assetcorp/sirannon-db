import { createHash } from 'node:crypto'
import * as v from 'valibot'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { MIGRATIONS_TABLE } from '../../core/internal-tables.js'
import { SQLITE_USER_VERSION_MAX } from '../../core/migrations/baseline.js'
import { mirrorSchemaVersion } from '../../core/migrations/schema-version.js'
import { MIGRATION_NAME_RE } from '../../core/migrations/types.js'
import { canonicaliseForChecksum } from '../../core/sync/canonicalise.js'
import {
  highestMigrationVersion,
  replaceMigrationHistory,
  selectAppliedMigrations,
} from '../../core/system-catalog/migrations-table.js'
import { selectTableExists } from '../../core/system-catalog/sqlite-catalog.js'
import { SyncError } from '../errors.js'

const entry = v.object({
  version: v.pipe(v.number(), v.safeInteger(), v.minValue(1), v.maxValue(SQLITE_USER_VERSION_MAX)),
  name: v.pipe(v.string(), v.regex(MIGRATION_NAME_RE)),
  checksum: v.nullable(v.pipe(v.string(), v.regex(/^[a-f0-9]{16}$/))),
})

/** Returns the applied versions and checksums from the source snapshot.
 * @param conn - The read connection holding the snapshot.
 * @returns One row per applied migration in version order.
 * @internal
 */
export async function snapshotMigrations(conn: SQLiteConnection): Promise<Record<string, unknown>[]> {
  if (!(await selectTableExists(conn, MIGRATIONS_TABLE))) return []
  return (await selectAppliedMigrations(conn)).map(row => ({ ...row }))
}

/** Returns the checksum of the schema page and its migration history.
 * @param schema - The schema statements.
 * @param rows - The migration records, or undefined for a legacy peer.
 * @returns The SHA-256 checksum.
 * @internal
 */
export function schemaPageChecksum(schema: readonly string[], rows?: Record<string, unknown>[]): string {
  return createHash('sha256')
    .update(canonicaliseForChecksum(rows === undefined ? schema : [schema, rows]))
    .digest('hex')
}

/** Restores the source's applied migration history as part of the schema copy.
 * @param conn - The replica writer.
 * @param rows - The migration records in the schema page.
 * @internal
 */
export async function restoreSnapshotMigrations(
  conn: SQLiteConnection,
  rows: Record<string, unknown>[],
): Promise<void> {
  const versions = rows.map(row => {
    const checked = v.safeParse(entry, {
      ...row,
      version: typeof row.version === 'bigint' ? Number(row.version) : row.version,
    })
    if (!checked.success) throw new SyncError('Invalid migration record in the schema snapshot')
    return checked.output
  })
  await replaceMigrationHistory(conn, versions)
  await mirrorSchemaVersion(conn, highestMigrationVersion(versions))
}
