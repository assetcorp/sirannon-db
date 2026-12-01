import * as v from 'valibot'
import type { SQLiteConnection } from '../driver/types.js'
import { SQLITE_USER_VERSION_MAX } from '../migrations/baseline.js'
import { mirrorSchemaVersion } from '../migrations/schema-version.js'
import { MIGRATION_NAME_RE } from '../migrations/types.js'
import { insertMigrationChange } from '../system-catalog/changes-table.js'
import {
  ensureMigrationsTable,
  prepareDeleteMigration,
  selectAppliedMigrationsNewestFirst,
  upsertReplicatedMigration,
} from '../system-catalog/migrations-table.js'
import { BatchValidationError } from './errors.js'
import type { ReplicationChange } from './types.js'

const historyEntry = v.object({
  version: v.pipe(v.number(), v.safeInteger(), v.minValue(1), v.maxValue(SQLITE_USER_VERSION_MAX)),
  name: v.pipe(v.string(), v.regex(MIGRATION_NAME_RE)),
  checksum: v.nullable(v.pipe(v.string(), v.regex(/^[a-f0-9]{16}$/))),
  direction: v.picklist(['up', 'down']),
})

export async function applyMigrationEntry(
  tx: SQLiteConnection,
  table: string,
  change: ReplicationChange,
  source: string,
): Promise<void> {
  const data = change.newData
  const parsed = v.safeParse(
    historyEntry,
    data && { ...data, version: typeof data.version === 'bigint' ? Number(data.version) : data.version },
  )
  if (change.table !== '__migration__' || !parsed.success)
    throw new BatchValidationError('Invalid replicated migration record')
  const entry = parsed.output
  await ensureMigrationsTable(tx)
  if (entry.direction === 'up') {
    if (!(await upsertReplicatedMigration(tx, entry)))
      throw new BatchValidationError('The replicated migration conflicts with the stored migration history')
  } else await (await prepareDeleteMigration(tx)).run(entry.version)
  await mirrorSchemaVersion(tx, (await selectAppliedMigrationsNewestFirst(tx))[0]?.version ?? 0)
  await insertMigrationChange(tx, table, entry, { nodeId: source, txId: change.txId, hlc: change.hlc })
}
