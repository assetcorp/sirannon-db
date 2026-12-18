import type { SQLiteConnection } from '../../core/driver/types.js'
import { CHANGES_TABLE } from '../../core/internal-tables.js'
import {
  deletePeerStates,
  deletePrimaryTermStart,
  selectAnchoredTerm,
  selectCopyRequestId,
  selectHistoryTransaction,
  selectMaxAssignedChangeSeq,
  selectMaxHistoryChangeSeq,
  selectNewestHistoryChange,
  selectPrimaryTermStart,
  selectSyncMetaRow,
  upsertAnchoredTerm,
  upsertPrimaryTermStart,
} from '../../core/system-catalog/index.js'
import { replicatesPages } from '../coordinator/page-record.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { StalePrimaryError } from '../errors.js'
import type { SyncHistoryPoint, SyncRequest } from '../types.js'
import { FIRST_PRIMARY_TERM } from './constants.js'
import { hasCurrentPrimaryAuthorityFor } from './coordinator-authority.js'
import { resetJoinerForCopy } from './copy-proof.js'
import type { ReplicationEngine } from './engine.js'
import { restartLagClock } from './in-sync-lag.js'
import { updateInSyncSetFromCurrent } from './in-sync-updates.js'
import { ResumeRequest } from './resume-request.js'
import { unrefTimer } from './timers.js'

/**
 * Holds where this node's change log meets the replication group's history. That covers the term whose primary this
 * node last reconciled its history with, and, while this node is primary, the log position at which its term began.
 *
 * @internal
 */
export class TermHistory {
  /** Is true once the engine has finished starting, so that no reconciliation begins while startup picks the sync phase. */
  active = false
  /** Holds the primary term whose history this node last reconciled its history with, or null before the first time. */
  anchoredTerm: bigint | null = null
  /** Is true when this node held primary authority in its reconciled term, so that it reconciles only once the group moves to a later term. */
  heldPrimaryInAnchoredTerm = false
  /** Holds the term whose start this node recorded as primary, or null before it records one. */
  termStartTerm: bigint | null = null
  /** Holds the newest history position in this node's change log when its term as primary began. */
  termStartSeq = 0n
  assignedBeforeTerm = 0n

  /** Is true from the moment this replica asks a new primary where their histories meet until it holds that history. */
  reconciling = false
  /** Holds the primary term in which this node last kept its unshared changes before a full copy, or null before then. */
  keptBeforeCopyTerm: bigint | null = null
  /** Holds the request ID of the last full copy that this node completed, or null before it completes one. */
  copyRequestId: string | null = null
  /** Holds the pending request in which this replica names its newest history transaction. */
  readonly resumeRequest = new ResumeRequest()
  /** Holds the term-start recording in progress, so that concurrent callers wait for one recording. */
  pendingTermStart: Promise<void> | null = null
  resumeHolds = new Map<string, { seq: bigint; release: () => void }>()
  private exclusiveQueue: Promise<unknown> = Promise.resolve()

  replicatedPosition(seq: bigint): bigint {
    return this.termStartSeq > 0n && seq > this.termStartSeq && seq <= this.assignedBeforeTerm ? this.termStartSeq : seq
  }

  holdForResume(engine: ReplicationEngine, peer: string, seq: bigint): void {
    const holds = this.resumeHolds
    const previous = holds.get(peer)
    const earliest = previous && previous.seq < seq ? previous.seq : seq
    engine.log.registerActiveSyncSeq(earliest)
    previous?.release()
    const release = () => {
      if (holds.get(peer)?.release !== release) return
      clearTimeout(timer)
      holds.delete(peer)
      engine.log.unregisterActiveSyncSeq(earliest)
    }
    const timer = setTimeout(release, engine.maxSyncDurationMs)
    unrefTimer(timer)
    holds.set(peer, { seq: earliest, release })
  }

  cancelResumes(): void {
    for (const hold of this.resumeHolds.values()) hold.release()
    this.resumeHolds = new Map()
  }

  /**
   * Runs `fn` after every function that an earlier call queued has settled, so that an inbound batch and a history
   * rollback never write at the same time.
   *
   * @param fn - The function to run.
   * @returns The value that `fn` resolves to.
   */
  exclusive<T>(fn: () => Promise<T>): Promise<T> {
    const ticket = this.exclusiveQueue.then(fn)
    this.exclusiveQueue = ticket.catch(() => undefined)
    return ticket
  }
}

/**
 * Returns the node IDs whose stamped changes form the replication group's history in this node's change log.
 *
 * @param engine - The engine whose group membership names the nodes.
 * @returns This node's ID and the group's voting data-bearing node IDs.
 *
 * @internal
 */
export function historyOrigins(engine: ReplicationEngine): string[] {
  return historyOriginsFor(engine.nodeId, engine.coordinatorState?.votingDataBearingNodeIds ?? [])
}

function historyOriginsFor(nodeId: string, voters: readonly string[]): string[] {
  return voters.includes(nodeId) ? [...voters] : [nodeId, ...voters]
}

/**
 * Records in this node's file that its first term as primary begins at the newest history position in its log, before
 * the node creates its group with itself as primary. A restart that finds the group named after this node then keeps
 * primary duty, even when the node stopped before it served a write. The recording resets every peer's progress, as
 * the start of any term does, and leaves the engine's term history unchanged, so that the first term start that the
 * node records after creating the group reuses this position and raises the group's durability point to it.
 *
 * @param engine - The engine of the node that creates the group.
 * @param voters - The voters that the node names in the group that it creates.
 *
 * @internal
 */
export async function recordFirstPrimaryTermStart(engine: ReplicationEngine, voters: readonly string[]): Promise<void> {
  const conn = engine.writerConn
  if (engine.host) engine.history.assignedBeforeTerm = engine.lastLocalSeq
  const seq = await selectMaxHistoryChangeSeq(conn, CHANGES_TABLE, historyOriginsFor(engine.nodeId, voters))
  await deletePeerStates(conn)
  engine.peerTracker.restartProgress(seq)
  await upsertPrimaryTermStart(conn, { term: FIRST_PRIMARY_TERM, seq })
}

/**
 * Forgets the first term start that this node recorded before it tried to create its group, once the group exists
 * without naming this node as its first primary, so that the node never reads that record as a term in which it held
 * primary duty.
 *
 * @param engine - The engine of the node that tried to create the group.
 * @param state - The group state that the coordinator holds.
 *
 * @internal
 */
export async function forgetUnheldFirstPrimaryTermStart(
  engine: ReplicationEngine,
  state: ReplicationGroupState,
): Promise<void> {
  if (state.primaryTerm !== FIRST_PRIMARY_TERM || state.currentPrimary?.nodeId === engine.nodeId) return
  const conn = engine.writerConn
  const recorded = await selectPrimaryTermStart(conn)
  if (recorded?.term === FIRST_PRIMARY_TERM) await deletePrimaryTermStart(conn)
}

/**
 * Loads the reconciled primary term from the database into the engine. When a node holds no recorded term, the engine
 * takes the current term if the node holds a complete copy, as a node that an earlier release wrote does, or if the
 * node starts with `initialSync` set to false, because the operator seeded its rows. An upgrade or a seeded start
 * therefore reconciles nothing, and the node reconciles its history at the next change of primary. A node whose file
 * records the start of a primary term but no sync at all held primary duty under an earlier release, so the engine
 * records a completed sync for it, and the node keeps its rows and skips a second copy.
 *
 * @param engine - The engine to load into.
 *
 * @internal
 */
export async function loadTermHistory(engine: ReplicationEngine): Promise<void> {
  if (!engine.isCoordinatorMode()) return
  const conn = engine.writerConn
  engine.history.copyRequestId = await selectCopyRequestId(conn)
  if ((await selectSyncMetaRow(conn)) === null && (await selectPrimaryTermStart(conn)) !== null) {
    await engine.log.setSyncMeta('ready')
  }
  const anchoredTerm = await selectAnchoredTerm(conn)
  if (anchoredTerm !== null) {
    const termStart = await selectPrimaryTermStart(conn)
    engine.history.anchoredTerm = anchoredTerm
    engine.history.heldPrimaryInAnchoredTerm = termStart !== null && termStart.term === anchoredTerm
    return
  }
  const state = engine.coordinatorState
  if (!state || (engine.initialSync && !(await engine.log.isSyncCompleted()))) return
  engine.history.anchoredTerm = state.primaryTerm
  await upsertAnchoredTerm(conn, state.primaryTerm)
}

/**
 * Returns a promise that settles once this node has recorded where its term as primary begins, which it does once per
 * term.
 *
 * The recording resets every peer's progress, because a replica's acknowledgements from an earlier term count
 * positions in another node's log. It also raises the group's durability point to the newest history position in this
 * node's log, so that the node admits no replica to the in-sync set before the replica holds that history. The node
 * also records that its file holds a complete copy, because its history is the group's, so that it keeps its rows
 * when it restarts as a replica. Last, the node records the term as the one whose history it holds, so that it
 * reconciles its history with the next primary's once it loses authority.
 *
 * A primary that the group shows as repairing or faulted records nothing, because its file may lack acknowledged
 * writes, and a term start that it recorded would let it keep primary duty when it restarts. A restarted primary that
 * still waits to prove that it lost no acknowledged write records nothing either, until it holds a new term.
 *
 * @param engine - The engine of the node that holds primary authority.
 * @returns A promise that settles once the term start is recorded, or at once when this node is not primary or the
 * group shows it as repairing or faulted.
 *
 * @internal
 */
export function ensurePrimaryTermStart(engine: ReplicationEngine): Promise<void> {
  const state = engine.coordinatorState
  if (replicatesPages(state) || state?.pageUpgrade) return Promise.resolve()
  const history = engine.history
  if (!state || !hasCurrentPrimaryAuthorityFor(engine, state) || engine.inSync.restartProof) return Promise.resolve()
  if (state.repairingNodeIds.includes(engine.nodeId) || state.faultedNodeIds.includes(engine.nodeId)) {
    return Promise.resolve()
  }
  if (history.termStartTerm === state.primaryTerm) return Promise.resolve()
  if (history.pendingTermStart) return history.pendingTermStart
  const pending = history
    .exclusive(() => recordPrimaryTermStart(engine, state))
    .finally(() => {
      history.pendingTermStart = null
    })
  history.pendingTermStart = pending
  return pending
}

async function recordPrimaryTermStart(engine: ReplicationEngine, state: ReplicationGroupState): Promise<void> {
  if (!engine.running || !engine.coordinatorAuthority || engine.coordinatorState?.primaryTerm !== state.primaryTerm)
    return
  const conn = engine.writerConn
  const term = state.primaryTerm
  const recorded = await selectPrimaryTermStart(conn)
  let seq: bigint
  if (recorded !== null && recorded.term === term) {
    seq = recorded.seq
  } else {
    const start = await conn.transaction(async tx => {
      const assigned = engine.host ? await selectMaxAssignedChangeSeq(tx) : undefined
      const position = await selectMaxHistoryChangeSeq(tx, CHANGES_TABLE, historyOrigins(engine))
      await deletePeerStates(tx)
      await upsertPrimaryTermStart(tx, { term, seq: position })
      return { assigned, position }
    })
    if (start.assigned !== undefined) engine.history.assignedBeforeTerm = start.assigned
    seq = start.position
    engine.peerTracker.restartProgress(seq)
  }
  if (!(await engine.log.isSyncCompleted())) await engine.log.setSyncMeta('ready')
  if (!(await raiseDurabilityPoint(engine, term, seq))) return
  await upsertAnchoredTerm(conn, term)
  engine.history.anchoredTerm = term
  engine.history.heldPrimaryInAnchoredTerm = true
  engine.history.termStartSeq = seq
  await engine.log.recoverReadBounds()
  if (replicatesPages(engine.coordinatorState) || engine.coordinatorState?.pageUpgrade) return
  if (engine.lastLocalSeq < engine.history.assignedBeforeTerm) engine.lastLocalSeq = engine.history.assignedBeforeTerm
  if (engine.lastLocalSeq < seq) engine.lastLocalSeq = seq
  engine.lastLocalSeq = engine.history.replicatedPosition(engine.lastLocalSeq)
  engine.inSync.acknowledgedSeq = seq
  engine.inSync.pendingAdmissions.clear()
  restartLagClock(engine)
  engine.history.termStartTerm = term
}

async function raiseDurabilityPoint(engine: ReplicationEngine, term: bigint, seq: bigint): Promise<boolean> {
  if (!engine.config.coordinator) return false
  try {
    await updateInSyncSetFromCurrent(engine, {
      purpose: 'the start of its term',
      primaryTerm: term,
      change: state =>
        state.durabilityPointSeq >= seq ? null : { inSyncNodeIds: state.inSyncNodeIds, durabilityPointSeq: seq },
    })
    return true
  } catch (err: unknown) {
    if (err instanceof StalePrimaryError) return false
    throw err
  }
}

/**
 * Returns the newest history transaction that a connection sees, which a full copy names so that the joiner can later
 * resume its history from the copy.
 *
 * @param engine - The engine whose group membership names the history's nodes.
 * @param conn - The connection that holds the copy's read snapshot.
 * @returns That transaction, or undefined outside coordinator mode or when the log holds no history.
 *
 * @internal
 */
export async function selectCopyHistoryPoint(
  engine: ReplicationEngine,
  conn: SQLiteConnection,
): Promise<SyncHistoryPoint | undefined> {
  if (!engine.isCoordinatorMode()) return undefined
  const newest = await selectNewestHistoryChange(conn, CHANGES_TABLE, historyOrigins(engine))
  return newest ? { hlc: newest.hlc, txId: newest.txId } : undefined
}

async function selectSharedHistoryPoint(
  engine: ReplicationEngine,
  tail: SyncHistoryPoint | undefined,
): Promise<{ point: SyncHistoryPoint; seq: bigint } | null> {
  const state = engine.coordinatorState
  if (!tail || !state || engine.history.termStartTerm !== state.primaryTerm) return null
  const conn = engine.writerConn
  const held = await selectHistoryTransaction(conn, CHANGES_TABLE, tail.txId)
  if (held !== null) return { point: { hlc: held.hlc, txId: held.txId }, seq: held.seq }
  const shared = await selectNewestHistoryChange(conn, CHANGES_TABLE, historyOrigins(engine), {
    maxSeq: engine.history.termStartSeq,
    beforeHlc: tail.hlc,
  })
  return shared ? { point: { hlc: shared.hlc, txId: shared.txId }, seq: shared.seq } : null
}

async function removeJoinerFromInSyncSet(engine: ReplicationEngine, joinerNodeId: string): Promise<void> {
  const primaryTerm = engine.coordinatorState?.primaryTerm
  if (primaryTerm === undefined) return
  await updateInSyncSetFromCurrent(engine, {
    purpose: 'the removal of a joiner that needs a full copy',
    primaryTerm,
    change: state =>
      state.inSyncNodeIds.includes(joinerNodeId)
        ? { inSyncNodeIds: state.inSyncNodeIds.filter(id => id !== joinerNodeId) }
        : null,
  })
}

/**
 * Answers a sync request that names the joiner's newest history transaction without streaming a copy.
 *
 * When this primary's log holds that transaction or an earlier transaction from before this node's term, the answer
 * is resumed. It names the last transaction that both nodes hold and the position after which this node resends its
 * history, and this node keeps that history from pruning until the joiner reports its position or the sync deadline
 * passes. Otherwise the answer tells the joiner to ask for a full copy.
 *
 * Before it tells a joiner to copy, and before it streams a copy for a request that names no transaction, this node
 * removes the joiner from the in-sync set, because the copy replaces the joiner's rows and the group must not promote
 * the joiner while it holds part of a copy. It also forgets what the joiner acknowledged over its current connection,
 * so that it admits the joiner again only on acknowledgements sent after the copy, and after a full copy only on
 * acknowledgements that name that copy's request. This node sends no answer to a request that names a transaction before it
 * has recorded the start of its term, and the joiner then asks again.
 *
 * @param engine - The engine of the primary that received the request.
 * @param request - The joiner's request.
 * @param fromPeerId - The joiner's node ID.
 * @returns True when this node sent the answer, and false when the request asks for a full copy.
 * @throws StalePrimaryError when this node loses primary duty before it removes the joiner from the in-sync set.
 *
 * @internal
 */
export async function answerSyncFromHistory(
  engine: ReplicationEngine,
  request: SyncRequest,
  fromPeerId: string,
): Promise<boolean> {
  if (request.historyTail && engine.history.termStartTerm !== engine.coordinatorState?.primaryTerm) return true
  const holds = engine.history.resumeHolds
  const shared = await selectSharedHistoryPoint(engine, request.historyTail)
  if (!engine.running || holds !== engine.history.resumeHolds) return true
  if (shared === null) {
    await resetJoinerForCopy(engine, fromPeerId, request)
    await removeJoinerFromInSyncSet(engine, fromPeerId)
    if (!request.historyTail) return false
    await engine.config.transport.sendSyncComplete(
      fromPeerId,
      engine.decorate({ requestId: request.requestId, snapshotSeq: 0n, manifests: [], resumed: false }),
    )
    return true
  }
  const heldSeq = shared.seq
  const point = shared.point
  engine.history.holdForResume(engine, fromPeerId, heldSeq)
  await engine.config.transport.sendSyncComplete(
    fromPeerId,
    engine.decorate({
      requestId: request.requestId,
      snapshotSeq: heldSeq,
      manifests: [],
      historyPoint: point,
      resumed: true,
    }),
  )
  return true
}
