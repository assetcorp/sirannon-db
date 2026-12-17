import { randomBytes } from 'node:crypto'
import { ensureCdcEpoch } from '../../core/cdc/epoch.js'
import { replicationPages } from '../../core/driver/pages.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { STAGED_CHANGES_TABLE } from '../../core/internal-tables.js'
import { NODE_ID_META_KEY } from '../../core/sync/stamper.js'
import { deletePeerStates, deleteRolledBackChanges, selectTableExists } from '../../core/system-catalog/index.js'
import { deleteMetaValue, upsertMetaValue } from '../../core/system-catalog/meta-table.js'
import { ensurePageCommits, insertPageCommit } from '../../core/system-catalog/page-commits-table.js'
import { deleteLocalHistory } from '../../core/system-catalog/replication-history-meta.js'
import { deleteAllStagedChanges, selectMaxStagedSeq } from '../../core/system-catalog/staged-changes-table.js'
import { deleteSyncState, selectSyncMetaRow } from '../../core/system-catalog/sync-state-table.js'
import type { ReplicationEngine } from '../engine/engine.js'
import { withReplicationLease } from '../node/pooled-writer.js'
import { PageFile } from './staging.js'

export const PAGE_BASE = 'page_snapshot'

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
    if (
      (await selectSyncMetaRow(conn)) ||
      ((await selectTableExists(conn, STAGED_CHANGES_TABLE)) && (await selectMaxStagedSeq(conn)) !== null)
    )
      await new PageFile(engine.database.path).snapshot(conn, true, randomBytes(16).toString('hex'))
    return conn.transaction(tx => commitBase(tx, commitId))
  })
  return { commitId, sequence }
}
