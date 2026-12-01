import { createHash } from 'node:crypto'
import * as v from 'valibot'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { SQLITE_USER_VERSION_MAX } from '../../core/migrations/baseline.js'
import { mirrorSchemaVersion } from '../../core/migrations/schema-version.js'
import { MIGRATION_NAME_RE } from '../../core/migrations/types.js'
import { canonicaliseForChecksum } from '../../core/sync/canonicalise.js'
import { BATCH_TARGET_BYTES, checkChangeBytes, maxChangeBytes, rowBytes } from '../../core/sync/change-bytes.js'
import {
  deleteCopyMigrations,
  ensureCopyMigrationsTable,
  prepareInsertCopyMigration,
} from '../../core/system-catalog/copy-migrations-table.js'
import { installCopiedMigrations, selectMigrationCopyRows } from '../../core/system-catalog/migrations-table.js'
import { SyncError } from '../errors.js'
import type { SyncBatch, SyncTableManifest } from '../types.js'
import type { ReplicationEngine } from './engine.js'
import type { ActiveSyncSession } from './internal-types.js'
import { advanceStreamDigest, matchesStreamDigest, type TableStreamDigest } from './sync-verification.js'

export const MIGRATION_COPY_PAGE = '__migrations__'
const entry = v.strictObject({
  version: v.pipe(v.number(), v.safeInteger(), v.minValue(1), v.maxValue(SQLITE_USER_VERSION_MAX)),
  name: v.pipe(v.string(), v.regex(MIGRATION_NAME_RE)),
  checksum: v.nullable(v.pipe(v.string(), v.regex(/^[a-f0-9]{16}$/))),
})

/**
 * Returns the checksum of the values in one copy page.
 * @param values - The schema statements or the rows of the page.
 * @returns The SHA-256 checksum in hexadecimal.
 * @internal
 */
export function copyPageChecksum(values: readonly unknown[]): string {
  return createHash('sha256').update(canonicaliseForChecksum(values)).digest('hex')
}

function migrationRecord(row: Record<string, unknown>, after: number, limit: number) {
  const checked = v.safeParse(entry, {
    ...row,
    version: typeof row.version === 'bigint' ? Number(row.version) : row.version,
  })
  if (!checked.success || checked.output.version <= after)
    throw new SyncError('Invalid or out-of-order migration record in the copy')
  checkChangeBytes(rowBytes(checked.output), limit, MIGRATION_COPY_PAGE)
  return checked.output
}

/**
 * Pages the applied history from the same SQLite snapshot as the schema and user rows.
 * @param conn - The snapshot connection.
 * @param limit - The largest encoded row that the group accepts.
 * @param rowLimit - The largest number of rows in a page.
 * @returns Pages in version order, including a final empty page when the history is empty.
 * @internal
 */
export async function* migrationCopyPages(
  conn: SQLiteConnection,
  limit: number,
  rowLimit: number,
): AsyncGenerator<{ rows: Record<string, unknown>[]; last: boolean }> {
  const target = Math.min(BATCH_TARGET_BYTES, limit)
  let rows: Record<string, unknown>[] = []
  let bytes = 0
  let version = 0
  for await (const source of selectMigrationCopyRows(conn, rowLimit, target)) {
    const row = migrationRecord({ ...source }, version, limit)
    version = row.version
    const size = rowBytes(row) + 6
    if (rows.length && (rows.length >= rowLimit || bytes + size > target)) {
      yield { rows, last: false }
      rows = []
      bytes = 0
    }
    rows.push(row)
    bytes += size
  }
  yield { rows, last: true }
}

/**
 * Sends the migration history after the schema when the group and the joiner support it.
 * @param engine - The source group.
 * @param session - The first copy and its pinned read connection.
 * @param send - Sends one page and waits for the joiner to store it.
 * @returns The migration manifest when both peers support the page.
 * @internal
 */
export async function sendMigrationHistory(
  engine: ReplicationEngine,
  session: ActiveSyncSession,
  send: (page: SyncBatch) => Promise<boolean>,
): Promise<SyncTableManifest | undefined> {
  if ((engine.coordinatorState?.featureLevel ?? 0) < 4) return
  const config = engine.config.coordinator
  const peer = engine.host
    ? engine.host.records?.sessions.get(session.joinerNodeId)
    : config && (await config.coordinator.getLiveNodeSession(config.clusterId, session.joinerNodeId))
  if ((peer?.featureLevel ?? 1) < 4) return
  const copy = new MigrationCopy()
  let batchIndex = 0
  for await (const { rows, last } of migrationCopyPages(
    session.readConn,
    maxChangeBytes(engine.config.maxChangeBytes),
    engine.syncBatchSize,
  )) {
    if (session.aborted) return
    const checksum = copyPageChecksum(rows)
    if (
      !(await send({
        requestId: session.requestId,
        table: MIGRATION_COPY_PAGE,
        batchIndex,
        rows,
        checksum,
        isLastBatchForTable: last,
      }))
    )
      return
    copy.record(rows, checksum, last)
    batchIndex++
  }
  return copy.manifest()
}

export class MigrationCopy {
  private digest?: TableStreamDigest
  private readonly keys = createHash('sha256')
  private lastVersion = 0
  complete = false

  record(rows: Record<string, unknown>[], checksum: string, last: boolean): void {
    for (const row of rows) this.keys.update(String(row.version))
    this.digest = advanceStreamDigest(this.digest, checksum, rows.length)
    this.complete = last
  }

  manifest(): SyncTableManifest {
    if (!this.digest || !this.complete) throw new SyncError('The migration history copy is incomplete')
    return {
      table: MIGRATION_COPY_PAGE,
      rowCount: this.digest.rowCount,
      pkHash: this.keys.copy().digest('hex'),
      batchDigest: this.digest.digest,
    }
  }

  matches(manifest: SyncTableManifest | undefined): boolean {
    return (
      this.complete &&
      !!manifest &&
      matchesStreamDigest(manifest, this.digest) &&
      manifest.pkHash === this.keys.copy().digest('hex')
    )
  }

  async stage(conn: SQLiteConnection, batch: SyncBatch, limit: number): Promise<void> {
    if (this.complete || batch.checksum !== copyPageChecksum(batch.rows))
      throw new SyncError('Invalid migration history page')
    let version = this.lastVersion
    await conn.transaction(async tx => {
      if (!this.digest) {
        await ensureCopyMigrationsTable(tx)
        await deleteCopyMigrations(tx)
      }
      const insert = await prepareInsertCopyMigration(tx)
      for (const row of batch.rows) {
        const record = migrationRecord(row, version, limit)
        await insert.run(record.version, record.name, record.checksum)
        version = record.version
      }
    })
    this.lastVersion = version
    this.record(batch.rows, batch.checksum, batch.isLastBatchForTable)
  }

  async install(tx: SQLiteConnection): Promise<void> {
    await installCopiedMigrations(tx)
    await mirrorSchemaVersion(tx, this.lastVersion)
    await deleteCopyMigrations(tx)
  }
}
