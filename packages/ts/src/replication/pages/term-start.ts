import { randomBytes } from 'node:crypto'
import { replaceEarlierTriggers, tablesWithEarlierTriggers } from '../../core/cdc/trigger-upgrade.js'
import { replicationPages } from '../../core/driver/pages.js'
import { CDC_TRIGGER_PREFIX } from '../../core/internal-tables.js'
import { selectCaptureTriggers } from '../../core/system-catalog/capture-triggers.js'
import { insertPageCommit } from '../../core/system-catalog/page-commits-table.js'
import { lacksVersionFloor } from '../coordinator/page-record.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { updateInSyncSetFromCurrent } from '../engine/in-sync-updates.js'
import { recoverHlcFromInstalledPages } from '../engine/startup.js'
import { ReplicationError } from '../errors.js'
import { withReplicationLease } from '../node/pooled-writer.js'
import type { PageGroup } from './group.js'
import { groupPageSnapshot } from './lost-snapshot.js'
import { owesVersionCommit, recordCommitVersion } from './position-reports.js'

/**
 * Starts this primary's term once the coordinator records the node's latest page commit as the durability point.
 *
 * The recorded in-sync lease proves that the node holds every write confirmed at `majority` or `all`, so the node
 * starts its term even when it lacks the previous durability commit, which only the primary that made it can hold.
 * When the new durability point has a lower sequence than the previous one, the node raises its highest assigned
 * sequence to the previous one before it confirms a write. The first primary of a group whose feature level includes
 * recorded versions also commits the version at once, so that its database holds one before any other voter copies it.
 * A primary that restores the version floor to the group's record commits a version above that floor at once, and so does
 * a primary whose recorded version the voters cannot rank, so that its database holds one that they compare. A primary
 * whose database holds change-capture triggers from an earlier version replaces them in that commit.
 *
 * @param group - The primary's page group.
 * @param state - The group state in which this node is the primary.
 * @returns A promise that settles once the node serves writes, or once the group changes before that.
 * @throws ReplicationError when the node has no page position or no longer holds its recorded in-sync lease.
 * @internal
 */
export async function startPageTerm(group: PageGroup, state: ReplicationGroupState): Promise<void> {
  const { engine, history } = group
  const epoch = group.epoch
  const snapshot = await groupPageSnapshot(engine, state)
  if (
    !history.current ||
    !engine.coordinatorAuthority ||
    state.inSyncSessionLeases?.[engine.nodeId] !== engine.host?.liveLease
  )
    throw new ReplicationError('The primary lacks a verified page position')
  if (group.replaced) await commitReplacement(group, state)
  const start = history.current
  await recoverHlcFromInstalledPages(engine)
  let earlierTriggers: string[] = []
  if (engine.tracker) {
    const { tracker, writerConn } = engine
    const tables = await engine.log.getTablesInFkOrder(writerConn)
    for (const table of tables) await tracker.adoptTable(writerConn, table)
    earlierTriggers = tablesWithEarlierTriggers(
      await selectCaptureTriggers(writerConn, CDC_TRIGGER_PREFIX, tracker.changeLogTable),
    )
  }
  let restoresVersionFloor = false
  const recorded = await updateInSyncSetFromCurrent(engine, {
    purpose: 'the first page commit of the term',
    known: state,
    primaryTerm: state.primaryTerm,
    change: base => {
      if (base.durabilityPointSeq > history.sequenceFloor) history.sequenceFloor = base.durabilityPointSeq
      restoresVersionFloor = lacksVersionFloor(base)
      return !restoresVersionFloor &&
        base.pageSnapshotId === snapshot &&
        base.durabilityCommitId === start.commitId &&
        base.durabilityPointSeq === start.sequence
        ? null
        : {
            inSyncNodeIds: base.inSyncNodeIds,
            durabilityPointSeq: start.sequence,
            durabilityCommitId: start.commitId,
            pageSnapshotId: snapshot,
          }
    },
  })
  const owesVersion = restoresVersionFloor || (await owesVersionCommit(engine.writerConn, recorded))
  if (
    epoch !== group.epoch ||
    !engine.running ||
    !engine.coordinatorAuthority ||
    state.primaryTerm !== engine.coordinatorState?.primaryTerm
  )
    return
  engine.history.termStartTerm = engine.history.anchoredTerm = state.primaryTerm
  engine.history.termStartSeq = engine.history.assignedBeforeTerm = start.sequence
  engine.inSync.acknowledgedSeq = start.sequence
  history.bind(state.primaryTerm)
  group.storage.reconcile()
  if (owesVersion || history.sequenceFloor > start.sequence || earlierTriggers.length > 0)
    await commitTermStart(group, state.primaryTerm, earlierTriggers)
  if (epoch !== group.epoch || engine.history.termStartTerm !== state.primaryTerm) return
  engine.syncState.phase = 'ready'
  engine.database.noteReadsServed()
}

async function commitTermStart({ engine }: PageGroup, term: bigint, earlierTriggers: string[]): Promise<void> {
  try {
    await engine.writerConn.transaction(async tx => {
      if (engine.tracker && earlierTriggers.length > 0)
        await replaceEarlierTriggers(tx, engine.tracker.changeLogTable, earlierTriggers)
    })
  } catch (error) {
    if (engine.history.termStartTerm === term) engine.history.termStartTerm = null
    throw error
  }
}

async function commitReplacement(group: PageGroup, state: ReplicationGroupState): Promise<void> {
  const { engine } = group
  const commitId = randomBytes(16).toString('hex')
  const sequence = await withReplicationLease(engine.writerConn, async conn => {
    await replicationPages(conn, { kind: 'enable' })
    return conn.transaction(async tx => {
      await recordCommitVersion(tx, state)
      return insertPageCommit(tx, commitId)
    })
  })
  await group.installation.record(commitId, commitId)
  group.retention.noteInstall(engine.nodeId, commitId)
  group.installed({ commitId, sequence })
  group.replaced = false
}
