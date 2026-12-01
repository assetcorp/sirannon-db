import { isReservedIdentifier } from '../../core/internal-tables.js'
import { checkChangeBytes, maxChangeBytes, rowBytes } from '../../core/sync/change-bytes.js'
import { SyncError } from '../errors.js'
import type { SyncBatch } from '../types.js'
import { IDENTIFIER_RE } from './constants.js'
import type { ReplicationEngine } from './engine.js'
import { copyPageChecksum } from './sync-migrations.js'
import { advanceStreamDigest } from './sync-verification.js'

/**
 * Verifies one user-table page and writes it to the joining database.
 * @param engine - The replica applying the copy.
 * @param batch - The page from the current source.
 * @returns A promise that settles once the replica has stored the rows and their digest.
 * @internal
 */
export async function receiveTablePage(engine: ReplicationEngine, batch: SyncBatch): Promise<void> {
  if (!engine.tracker) throw new SyncError('A table copy requires change capture')
  if (!IDENTIFIER_RE.test(batch.table) || isReservedIdentifier(batch.table)) {
    throw new SyncError(`Invalid table name in sync batch: ${batch.table}`)
  }

  const limit = maxChangeBytes(engine.config.maxChangeBytes)
  for (const row of batch.rows) checkChangeBytes(rowBytes(row), limit, batch.table)
  const expectedChecksum = copyPageChecksum(batch.rows)
  if (batch.checksum !== expectedChecksum) {
    throw new SyncError(`Checksum mismatch for ${batch.table} batch ${batch.batchIndex}`)
  }

  if (batch.batchIndex === 0 && !engine.syncState.completedTables.includes(batch.table)) {
    engine.syncTableDigests.delete(batch.table)
    await engine.tracker.stopCapturing(engine.writerConn, batch.table)
    await engine.writerConn.exec(`DELETE FROM "${batch.table}"`)
  }

  if (batch.rows.length > 0) {
    const columns = Object.keys(batch.rows[0])
    if (columns.length === 0) {
      throw new SyncError(`No columns in sync batch for ${batch.table}`)
    }
    for (const col of columns) {
      if (!IDENTIFIER_RE.test(col)) {
        throw new SyncError(`Invalid column name '${col}' in sync batch for ${batch.table}`)
      }
    }
    const columnSet = new Set(columns)
    for (const row of batch.rows) {
      const keys = Object.keys(row)
      if (keys.length !== columns.length || keys.some(k => !columnSet.has(k))) {
        throw new SyncError(`Row columns do not match batch columns for ${batch.table}`)
      }
    }
    const placeholders = columns.map(() => '?').join(', ')
    const colNames = columns.map(c => `"${c}"`).join(', ')
    const insertSql = `INSERT INTO "${batch.table}" (${colNames}) VALUES (${placeholders})`

    await engine.writerConn.transaction(async tx => {
      const stmt = await tx.prepare(insertSql)
      for (const row of batch.rows) {
        const values = columns.map(c => row[c])
        await stmt.run(...values)
      }
    })
  }

  engine.syncTableDigests.set(
    batch.table,
    advanceStreamDigest(engine.syncTableDigests.get(batch.table), batch.checksum, batch.rows.length),
  )

  if (batch.isLastBatchForTable) {
    await engine.log.setSyncTableStatus(batch.table, 'completed')
    engine.syncState.completedTables.push(batch.table)
    engine.expectedBatchIndex.delete(batch.table)
  }
}
