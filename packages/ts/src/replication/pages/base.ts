import { randomBytes } from 'node:crypto'
import { ensureCdcEpoch } from '../../core/cdc/epoch.js'
import { replicationPages } from '../../core/driver/pages.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { STAGED_CHANGES_TABLE } from '../../core/internal-tables.js'
import { NODE_ID_META_KEY } from '../../core/sync/stamper.js'
import { deletePeerStates, deleteRolledBackChanges, selectTableExists } from '../../core/system-catalog/index.js'
import { deleteMetaValue, upsertMetaValue } from '../../core/system-catalog/meta-table.js'
import { dropPageCommits, ensurePageCommits, insertPageCommit } from '../../core/system-catalog/page-commits-table.js'
import { deleteLocalHistory } from '../../core/system-catalog/replication-history-meta.js'
import { deleteAllStagedChanges } from '../../core/system-catalog/staged-changes-table.js'
import { deleteSyncState } from '../../core/system-catalog/sync-state-table.js'
import { PAGE_FEATURE_LEVEL, ROW_EXPIRY_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import type { ReplicationEngine } from '../engine/engine.js'
import { withReplicationLease } from '../node/pooled-writer.js'
import { keepRolledBackChanges } from './kept-changes.js'
import type { Installation } from './staging.js'

export const PAGE_BASE = 'page_snapshot'

/**
 * Checks the feature level that an operator selects for a new hosted group.
 * @param level - The selected level, or undefined when the operator selects none.
 * @throws RangeError for a level other than 5 or 6.
 * @internal
 */
export function assertCreationLevel(level: number | undefined): void {
  if (level !== undefined && level !== ROW_EXPIRY_FEATURE_LEVEL && level !== PAGE_FEATURE_LEVEL)
    throw new RangeError('A hosted group must start at feature level 5 or 6')
}

/**
 * Records the first page commit without the source node's local replication state.
 * @param tx - The transaction that prepares a new group or an upgrade snapshot.
 * @param id - The ID of the first page commit.
 * @returns The highest sequence that SQLite has assigned to the change log.
 * @internal
 */
export async function commitBase(tx: SQLiteConnection, id: string) {
  await deletePeerStates(tx)
  await deleteSyncState(tx)
  await deleteLocalHistory(tx)
  await deleteMetaValue(tx, NODE_ID_META_KEY)
  await deleteRolledBackChanges(tx)
  if (await selectTableExists(tx, STAGED_CHANGES_TABLE)) await deleteAllStagedChanges(tx)
  await ensureCdcEpoch(tx)
  await upsertMetaValue(tx, PAGE_BASE, id)
  await ensurePageCommits(tx)
  return insertPageCommit(tx, id)
}

/**
 * Starts page replication in the primary's file before the coordinator publishes the group.
 * @param engine - The first primary of the new group.
 * @returns The commit ID and sequence that the coordinator records together.
 * @internal
 */
export async function createBase(engine: ReplicationEngine) {
  const commitId = randomBytes(16).toString('hex')
  const sequence = await withReplicationLease(engine.writerConn, async conn => {
    await replicationPages(conn, { kind: 'enable' })
    await keepRolledBackChanges(engine, conn)
    return conn.transaction(tx => commitBase(tx, commitId))
  })
  return { commitId, sequence }
}

/**
 * Removes the page history that {@link createBase} committed, once the coordinator has refused the group with page
 * replication, so that the file can start a group with row replication.
 * @param engine - The first primary of the group that the coordinator refused.
 * @param installation - The receipt that this node keeps for its page history.
 * @returns A promise that settles once the file holds no page history.
 * @internal
 */
export async function removeBase(engine: ReplicationEngine, installation: Installation): Promise<void> {
  await installation.invalidate()
  await withReplicationLease(engine.writerConn, conn =>
    conn.transaction(async tx => {
      await deleteMetaValue(tx, PAGE_BASE)
      await dropPageCommits(tx)
    }),
  )
}
