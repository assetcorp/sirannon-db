import type { SQLiteConnection } from '../../core/driver/types.js'
import { selectMaxAssignedChangeSeq } from '../../core/system-catalog/changes-table.js'
import type { ReplicationEngine } from './engine.js'
import { selectCopyHistoryPoint } from './term-history.js'

/**
 * Opens a read transaction for a first copy at one source log position.
 * @param engine - The source group.
 * @param open - The factory for a separate read connection.
 * @returns The pinned connection, its log and history positions, and the tables in foreign-key order.
 * @internal
 */
export async function openCopySnapshot(engine: ReplicationEngine, open: () => Promise<SQLiteConnection>) {
  const conn = await open()
  try {
    await conn.exec('BEGIN')
    const snapshotSeq = await selectMaxAssignedChangeSeq(conn)
    const historyPoint = await selectCopyHistoryPoint(engine, conn)
    const allTables = await engine.log.getTablesInFkOrder(conn)
    return { readConn: conn, snapshotSeq, historyPoint, allTables }
  } catch (error) {
    await conn.close()
    throw error
  }
}
