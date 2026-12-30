import type { PagePosition } from '../../core/driver/pages.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import {
  type PageCommitVersion,
  selectPageCommitVersion,
  upsertPageCommitVersion,
} from '../../core/system-catalog/page-commit-version-meta.js'
import { COMMIT_VERSION_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { FIRST_PRIMARY_TERM } from '../engine/constants.js'
import { reportEngineError } from '../engine/report-error.js'
import { noteRestartReport } from '../engine/restart-proof.js'
import type { ReplicationAck } from '../types.js'
import type { PageHistory } from './history.js'

/**
 * The latest commit in a voter's history, and the version of the group's state that the voter's database records.
 * @internal
 */
export interface PageReport {
  /** The latest commit, or null when the voter's file holds no completed copy. */
  readonly position: PagePosition | null
  /** The version, or null when the voter's database records none. */
  readonly version: PageCommitVersion | null
}

/**
 * Records the version of the group's state in the transaction of a page commit, in a group whose feature level includes
 * recorded versions.
 *
 * @param tx - The primary's transaction.
 * @param state - The group state in which this node is the primary.
 * @returns True once the transaction holds the version, and false for a group below that level.
 * @internal
 */
export async function recordCommitVersion(tx: SQLiteConnection, state: ReplicationGroupState | null): Promise<boolean> {
  if (!state || state.featureLevel < COMMIT_VERSION_FEATURE_LEVEL) return false
  await upsertPageCommitVersion(tx, { version: state.version, storeId: state.storeId })
  return true
}

/**
 * Returns the fields that a voter adds to its restart and takeover reports.
 *
 * Read the reported position before you call the function. A commit between the two reads can then only make the report
 * higher, so a node that compares it never misses a confirmed write.
 *
 * @param conn - The connection that holds the voter's database image.
 * @returns The recorded version and the ID of the store that assigns it, or no fields when the database records none.
 * @internal
 */
export async function commitVersionFields(
  conn: SQLiteConnection,
): Promise<{ commitVersion?: bigint; commitStoreId?: string }> {
  const recorded = await selectPageCommitVersion(conn)
  return recorded ? { commitVersion: recorded.version, commitStoreId: recorded.storeId } : {}
}

/**
 * Returns whether this node's history includes the commit that the coordinator records as the durability point.
 *
 * @param history - This node's page history.
 * @param state - The group state that holds the durability point.
 * @returns True when the history includes the commit, or when the record holds none.
 * @internal
 */
export async function holdsDurabilityCommit(history: PageHistory, state: ReplicationGroupState): Promise<boolean> {
  const { durabilityCommitId, durabilityPointSeq } = state
  return durabilityCommitId === undefined || history.contains(durabilityCommitId, durabilityPointSeq)
}

function ranks({ storeId, commitVersionFloor }: ReplicationGroupState, recorded: PageCommitVersion): boolean {
  return recorded.storeId === storeId && commitVersionFloor !== undefined && recorded.version > commitVersionFloor
}

function precedesFloor({ storeId, commitVersionFloor }: ReplicationGroupState, recorded: PageCommitVersion | null) {
  if (!recorded) return true
  return recorded.storeId === storeId && commitVersionFloor !== undefined && recorded.version <= commitVersionFloor
}

/**
 * Returns whether a primary has to commit its version before it serves writes. That is the case for the first primary of a
 * group while its database records no version. It is also the case for a primary whose recorded version comes from another
 * store, or is at or below the group's floor, because the voters cannot rank such a version.
 *
 * The answer depends only on the database and the group's record, so a primary that fails to make the commit, or that
 * restarts before the commit, gets the same answer again. A later primary whose database records no version makes no such
 * commit, because an operator can restore the coordinator to a level that compares commits alone, where two voters with
 * different commits can keep the group without a primary.
 *
 * @param conn - The connection that holds the primary's database image.
 * @param state - The group state in which this node is the primary.
 * @returns False once the database records a version that ranks, and false for a group below feature level 7.
 * @internal
 */
export async function owesVersionCommit(conn: SQLiteConnection, state: ReplicationGroupState): Promise<boolean> {
  if (state.featureLevel < COMMIT_VERSION_FEATURE_LEVEL) return false
  const recorded = await selectPageCommitVersion(conn)
  return recorded === null ? state.primaryTerm === FIRST_PRIMARY_TERM : !ranks(state, recorded)
}

/**
 * Returns whether this node's history is at least as new as the commit that another voter reports.
 *
 * In a group whose feature level includes recorded versions, the versions decide first, because each primary holds every
 * confirmed write of the primaries before it and records a higher version than they do. A database with a version above the
 * group's floor is therefore newer than one that records no version, and newer than one with a version from the same store
 * at or below the floor. A version from another store has no such order, and neither do two versions at or below the
 * floor, so this node's history then has to include the reported commit.
 *
 * When neither database records a version, the group's durability commit has to be in this node's history. A report from
 * below the durability point is then no higher, because a primary that lowers that point raises its assigned sequence to
 * the previous one before it confirms a write, so a voter below the point holds no confirmed write that this node lacks.
 *
 * @param history - This node's page history.
 * @param state - The group state that holds the durability point.
 * @param report - The voter's report.
 * @returns False when the voter can hold a confirmed write that this node lacks.
 * @internal
 */
export async function includesReport(
  history: PageHistory,
  state: ReplicationGroupState,
  { position, version: reported }: PageReport,
): Promise<boolean> {
  const comparesVersions = state.featureLevel >= COMMIT_VERSION_FEATURE_LEVEL
  if (!position) return comparesVersions
  if (comparesVersions) {
    const recorded = await selectPageCommitVersion(history.engine.writerConn)
    const recordedRanks = recorded !== null && ranks(state, recorded)
    const reportedRanks = reported !== null && ranks(state, reported)
    if (recordedRanks && precedesFloor(state, reported)) return true
    if (reportedRanks && precedesFloor(state, recorded)) return false
    if (recordedRanks && reportedRanks && recorded.version !== reported.version)
      return recorded.version > reported.version
    if (recorded || reported) return history.contains(position.commitId, position.sequence)
  }
  if (!(await holdsDurabilityCommit(history, state))) return false
  if (state.durabilityCommitId !== undefined && position.sequence < state.durabilityPointSeq) return true
  return history.contains(position.commitId, position.sequence)
}

function restartReport({ commitId, ackedSeq, commitVersion, commitStoreId }: ReplicationAck): PageReport | null {
  if (commitId === undefined || (commitVersion === undefined) !== !commitStoreId) return null
  const version =
    commitVersion !== undefined && commitStoreId ? { version: commitVersion, storeId: commitStoreId } : null
  if (commitId) return { position: { commitId, sequence: ackedSeq }, version }
  return ackedSeq === 0n && !version ? { position: null, version } : null
}

/**
 * Counts another voter's position report towards the proof that a restarted primary holds every confirmed write.
 *
 * @param history - The restarted primary's page history, whose engine awaits the proof.
 * @param state - The group state in which this node is the primary.
 * @param peer - The voter that sends the report.
 * @param ack - The report. The function ignores one that holds either a version or a store ID without the other.
 * @internal
 */
export function receiveRestartReport(
  history: PageHistory,
  state: ReplicationGroupState,
  peer: string,
  ack: ReplicationAck,
): void {
  const { engine, transport } = history
  const proof = engine.inSync.restartProof
  const opening = transport.remoteIds.get(peer)
  const lease = engine.host?.peerLease(engine, peer)
  const report = restartReport(ack)
  if (!proof || !opening || !lease || !report) return
  if (!report.position && state.featureLevel < COMMIT_VERSION_FEATURE_LEVEL) return
  void includesReport(history, state, report)
    .then(async includes => {
      const counts = includes && (await holdsDurabilityCommit(history, state))
      if (
        engine.inSync.restartProof !== proof ||
        state.primaryTerm !== engine.coordinatorState?.primaryTerm ||
        transport.remoteIds.get(peer) !== opening ||
        engine.host?.peerLease(engine, peer) !== lease
      )
        return
      const position = ack.ackedSeq < proof.highestAssignedSeq ? ack.ackedSeq : proof.highestAssignedSeq
      await noteRestartReport(engine, peer, counts ? position : null)
    })
    .catch(error => reportEngineError(engine, error, 'page-restart', true))
}
