import type { SQLiteConnection } from '../../core/driver/types.js'
import {
  type PageCommitTerm,
  selectPageCommitTerm,
  upsertPageCommitTerm,
} from '../../core/system-catalog/page-commit-term-meta.js'
import { COMMIT_TERM_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { reportEngineError } from '../engine/report-error.js'
import { noteRestartReport } from '../engine/restart-proof.js'
import type { ReplicationAck } from '../types.js'
import type { PageHistory } from './history.js'

/**
 * The latest commit in a voter's history, and the primary term that the voter's database records for it.
 * @internal
 */
export interface PageReport {
  readonly commitId: string
  readonly sequence: bigint
  /** The term, or null when the voter's database records none. */
  readonly term: PageCommitTerm | null
}

/**
 * Records the primary's term in the transaction of a page commit, in a group whose feature level includes commit terms.
 *
 * @param tx - The primary's transaction.
 * @param state - The group state in which this node is the primary.
 * @returns True once the transaction holds the term, and false for a group below that level.
 * @internal
 */
export async function recordCommitTerm(tx: SQLiteConnection, state: ReplicationGroupState | null): Promise<boolean> {
  if (!state || state.featureLevel < COMMIT_TERM_FEATURE_LEVEL) return false
  await upsertPageCommitTerm(tx, { term: state.primaryTerm, storeId: state.storeId })
  return true
}

/**
 * Returns the fields that a voter adds to its restart and takeover reports.
 *
 * Read the reported position before you call the function. A commit between the two reads can then only make the report
 * higher, so a node that compares it never misses a confirmed write.
 *
 * @param conn - The connection that holds the voter's database image.
 * @returns The recorded term and the ID of the store that assigns it, or no fields when the database records none.
 * @internal
 */
export async function commitTermFields(
  conn: SQLiteConnection,
): Promise<{ commitTerm?: bigint; commitStoreId?: string }> {
  const recorded = await selectPageCommitTerm(conn)
  return recorded ? { commitTerm: recorded.term, commitStoreId: recorded.storeId } : {}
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

/**
 * Returns whether this node's history is at least as new as the commit that another voter reports.
 *
 * The recorded terms decide first in a group whose feature level includes them, because each primary holds every
 * confirmed write of the terms before its term. Two stores can assign the same term to different primaries, so
 * this node's history has to include the commit when the terms are equal or come from different stores.
 *
 * Without a recorded term on either side, the group's durability commit has to be in this node's history. A report from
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
  report: PageReport,
): Promise<boolean> {
  if (state.featureLevel >= COMMIT_TERM_FEATURE_LEVEL) {
    const recorded = await selectPageCommitTerm(history.engine.writerConn)
    const reported = report.term
    if (recorded || reported) {
      if (!recorded || !reported) return recorded !== null
      if (recorded.storeId === reported.storeId && recorded.term !== reported.term) return recorded.term > reported.term
      return history.contains(report.commitId, report.sequence)
    }
  }
  if (!(await holdsDurabilityCommit(history, state))) return false
  if (state.durabilityCommitId !== undefined && report.sequence < state.durabilityPointSeq) return true
  return history.contains(report.commitId, report.sequence)
}

/**
 * Counts another voter's position report towards the proof that a restarted primary holds every confirmed write.
 *
 * @param history - The restarted primary's page history, whose engine awaits the proof.
 * @param state - The group state in which this node is the primary.
 * @param peer - The voter that sends the report.
 * @param ack - The report. The function ignores one that holds either a commit term or a store ID without the other.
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
  const { commitId, commitTerm, commitStoreId } = ack
  if (!proof || !opening || !lease || !commitId || (commitTerm === undefined) !== !commitStoreId) return
  const term = commitTerm !== undefined && commitStoreId ? { term: commitTerm, storeId: commitStoreId } : null
  void includesReport(history, state, { commitId, sequence: ack.ackedSeq, term })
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
