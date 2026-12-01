import type { SQLiteConnection } from '../../core/driver/types.js'
import { selectMaxAssignedChangeSeq } from '../../core/system-catalog/changes-table.js'
import type { ReplicationEngine } from './engine.js'
import { selectCopyHistoryPoint } from './term-history.js'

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
