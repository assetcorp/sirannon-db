import type { SQLiteConnection } from '../../core/driver/types.js'
import { maxChangeBytes } from '../../core/sync/change-bytes.js'
import { selectMaxAssignedChangeSeq } from '../../core/system-catalog/changes-table.js'
import { ReplicationError } from '../errors.js'
import { snapshotPageRows, startupStorageBounds } from '../log/snapshot-bytes.js'
import type { ReplicationEngine } from './engine.js'
import { selectCopyHistoryPoint } from './shared-history.js'
import { migrationCopyPages } from './sync-migrations.js'
import { historyOrigins } from './term-history.js'

export async function validateExistingRows(engine: ReplicationEngine): Promise<string[]> {
  const limit = maxChangeBytes(engine.config.maxChangeBytes)
  async function check(conn: SQLiteConnection): Promise<string[]> {
    const tables = await engine.log.getTablesInFkOrder(conn)
    const storage = await startupStorageBounds(conn, limit)
    for (const table of tables) {
      if (engine.host && ['__schema__', '__migrations__', '__expiry_rules__'].includes(table.toLowerCase()))
        throw new ReplicationError(`The table '${table}' uses a reserved first-sync page name`)
      await snapshotPageRows(conn, table, limit, engine.syncBatchSize, storage)
    }
    if (engine.host) {
      for await (const page of migrationCopyPages(conn, limit, engine.syncBatchSize)) if (page.last) break
    }
    return tables
  }
  const open = engine.host && engine.snapshotConnectionFactory
  if (!open) return engine.writerConn.transaction(check)
  const reader = await open()
  try {
    await reader.exec('BEGIN')
    return await check(reader)
  } finally {
    await reader.close()
  }
}

export async function openCopySnapshot(engine: ReplicationEngine, open: () => Promise<SQLiteConnection>) {
  const conn = await open()
  try {
    await conn.exec('BEGIN')
    const snapshotSeq = await selectMaxAssignedChangeSeq(conn)
    const historyPoint = engine.isCoordinatorMode()
      ? await selectCopyHistoryPoint(conn, historyOrigins(engine))
      : undefined
    const allTables = await engine.log.getTablesInFkOrder(conn)
    return { readConn: conn, snapshotSeq, historyPoint, allTables }
  } catch (error) {
    await conn.close()
    throw error
  }
}
