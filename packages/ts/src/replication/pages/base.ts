import { randomBytes } from 'node:crypto'
import { ensureCdcEpoch } from '../../core/cdc/epoch.js'
import { replicationPages } from '../../core/driver/pages.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { CHANGES_TABLE, STAGED_CHANGES_TABLE } from '../../core/internal-tables.js'
import { NODE_ID_META_KEY } from '../../core/sync/stamper.js'
import {
  deletePeerStates,
  deleteRolledBackChanges,
  ensureCompactVersions,
  restoreEarlierVersions,
  selectTableExists,
  selectVersionLayout,
} from '../../core/system-catalog/index.js'
import { deleteMetaValue, upsertMetaValue } from '../../core/system-catalog/meta-table.js'
import { deletePageCommitVersion } from '../../core/system-catalog/page-commit-version-meta.js'
import { dropPageCommits, ensurePageCommits, insertPageCommit } from '../../core/system-catalog/page-commits-table.js'
import { deleteLocalHistory } from '../../core/system-catalog/replication-history-meta.js'
import { deleteAllStagedChanges } from '../../core/system-catalog/staged-changes-table.js'
import { deleteSyncState } from '../../core/system-catalog/sync-state-table.js'
import {
  COMPACT_VERSIONS_FEATURE_LEVEL,
  PAGE_FEATURE_LEVEL,
  ROW_EXPIRY_FEATURE_LEVEL,
} from '../coordinator/group-rules.js'
import type { ReplicationEngine } from '../engine/engine.js'
import { StateOps } from '../log/state.js'
import { withReplicationLease } from '../node/pooled-writer.js'
import { keepRolledBackChanges } from './kept-changes.js'
import type { Installation } from './staging.js'

export const PAGE_BASE = 'page_snapshot'
const CREATION_LEVELS = [ROW_EXPIRY_FEATURE_LEVEL, PAGE_FEATURE_LEVEL, COMPACT_VERSIONS_FEATURE_LEVEL]

/**
 * Checks the feature level that an operator selects for a new hosted group.
 * @param level - The selected level, or undefined when the operator selects none.
 * @throws RangeError for a level other than 5, 6, or 7.
 * @internal
 */
export function assertCreationLevel(level: number | undefined): void {
  if (level !== undefined && !CREATION_LEVELS.includes(level))
    throw new RangeError('A hosted group must start at feature level 5, 6, or 7')
}

async function settleVersionLayout(tx: SQLiteConnection, level: number): Promise<void> {
  if (level < COMPACT_VERSIONS_FEATURE_LEVEL) return restoreEarlierVersions(tx)
  const { compact, earlier } = await selectVersionLayout(tx)
  if (!compact && earlier === null) await ensureCompactVersions(tx)
}

/**
 * Records the first page commit without the source node's local replication state. The column versions take the form
 * that every release at the group's feature level can read. The stored clock is at or past every timestamp in the file,
 * so a later primary can start from that clock without a read of every version.
 * @param tx - The transaction that prepares a new group or an upgrade snapshot.
 * @param id - The ID of the first page commit.
 * @param level - The feature level of the group that receives the pages.
 * @returns The highest sequence that SQLite has assigned to the change log.
 * @internal
 */
export async function commitBase(tx: SQLiteConnection, id: string, level: number) {
  await settleVersionLayout(tx, level)
  await new StateOps(tx).persistLatestHlc(CHANGES_TABLE)
  await deletePeerStates(tx)
  await deleteSyncState(tx)
  await deleteLocalHistory(tx)
  await deleteMetaValue(tx, NODE_ID_META_KEY)
  await deleteRolledBackChanges(tx)
  if (await selectTableExists(tx, STAGED_CHANGES_TABLE)) await deleteAllStagedChanges(tx)
  await ensureCdcEpoch(tx)
  await deletePageCommitVersion(tx)
  await upsertMetaValue(tx, PAGE_BASE, id)
  await ensurePageCommits(tx)
  return insertPageCommit(tx, id)
}

/**
 * Starts page replication in the primary's file before the coordinator publishes the group. The receipt marks the
 * creation as unfinished before the commit, so that the next start can tell this commit from the history of a group.
 * @param engine - The first primary of the new group.
 * @param installation - The receipt that this node keeps for its page history.
 * @param clusterId - The cluster of the new group.
 * @param level - The feature level of the new group.
 * @returns The commit ID and sequence that the coordinator records together.
 * @internal
 */
export async function createBase(
  engine: ReplicationEngine,
  installation: Installation,
  clusterId: string,
  level: number,
) {
  const commitId = randomBytes(16).toString('hex')
  await installation.record(commitId, commitId, clusterId)
  const sequence = await withReplicationLease(engine.writerConn, async conn => {
    await replicationPages(conn, { kind: 'enable' })
    await keepRolledBackChanges(engine, conn)
    return conn.transaction(tx => commitBase(tx, commitId, level))
  })
  return { commitId, sequence }
}

/**
 * Removes the page history that {@link createBase} committed for a group that the coordinator never recorded, so that
 * the file can start or join a group at any level. The receipt goes last, so that the next start can finish a removal
 * that a crash cut off.
 * @param engine - The engine of the database that holds the commit.
 * @param installation - The receipt that this node keeps for its page history.
 * @returns A promise that settles once the file holds no page history.
 * @internal
 */
export async function removeBase(engine: ReplicationEngine, installation: Installation): Promise<void> {
  await withReplicationLease(engine.writerConn, conn =>
    conn.transaction(async tx => {
      await deleteMetaValue(tx, PAGE_BASE)
      await deletePageCommitVersion(tx)
      await dropPageCommits(tx)
    }),
  )
  await installation.invalidate()
}
