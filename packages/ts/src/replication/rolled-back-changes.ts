import type { SQLiteConnection } from '../core/driver/types.js'
import {
  deleteLocalRolledBackChanges,
  selectLocalRolledBackChanges,
} from '../core/system-catalog/local-rolled-back-changes-table.js'
import { selectMetaValue } from '../core/system-catalog/meta-table.js'
import {
  deleteRolledBackChanges,
  ensureRolledBackChangesTable,
  type RolledBackChange,
  selectRolledBackChanges,
} from '../core/system-catalog/rolled-back-changes-table.js'
import type { ReplicationEngine } from './engine/engine.js'
import { withLocalRolledBackChanges } from './local-rolled-back-changes.js'
import { withReplicationLease } from './node/pooled-writer.js'
import { PAGE_BASE } from './pages/base.js'

function withDatabaseChanges<T>(
  engine: ReplicationEngine,
  work: (conn: SQLiteConnection) => Promise<T>,
): Promise<{ value: T } | null> {
  return withReplicationLease(engine.writerConn, async conn => {
    if ((await selectMetaValue(conn, PAGE_BASE)) !== null) return null
    await ensureRolledBackChangesTable(conn)
    return { value: await work(conn) }
  })
}

/**
 * Returns every change that this node undid when it reconciled its history with a new primary's, oldest first, so
 * that an operator can review the writes that only this node held and apply again the ones that still matter.
 *
 * A node keeps these changes after it gives up primary duty with writes that no other voter received, and after a
 * full copy replaces rows that it wrote later than the copy. The node keeps them until
 * {@link clearRolledBackChanges} deletes them. From feature level 6 the node keeps them in a file next to the database,
 * because every replica's database holds the primary's pages.
 *
 * @param engine - The engine of the node whose rolled-back changes to read.
 * @returns The rolled-back changes, or an empty list when the node has undone none.
 *
 * @public
 */
export function rolledBackChanges(engine: ReplicationEngine): Promise<RolledBackChange[]> {
  return engine.history.exclusive(async () => {
    const inDatabase = await withDatabaseChanges(engine, selectRolledBackChanges)
    const inStore = (await withLocalRolledBackChanges(engine.database, false, selectLocalRolledBackChanges)) ?? []
    if (!inDatabase) return inStore
    const stored = new Set(inStore.map(change => `${change.seq} ${change.txId}`))
    return [...inStore, ...inDatabase.value.filter(change => !stored.has(`${change.seq} ${change.txId}`))]
  })
}

/**
 * Deletes every change that this node keeps from its rollbacks, once an operator has reviewed them through
 * {@link rolledBackChanges}.
 *
 * @param engine - The engine of the node whose rolled-back changes to delete.
 * @returns A promise that settles once the node has deleted them.
 *
 * @public
 */
export function clearRolledBackChanges(engine: ReplicationEngine): Promise<void> {
  return engine.history.exclusive(async () => {
    await withDatabaseChanges(engine, deleteRolledBackChanges)
    await withLocalRolledBackChanges(engine.database, false, deleteLocalRolledBackChanges)
  })
}
