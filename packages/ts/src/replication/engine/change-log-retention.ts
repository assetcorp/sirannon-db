import type { ReplicatedChangeLog } from '../../core/cdc/change-log-guard.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { CHANGES_TABLE } from '../../core/internal-tables.js'
import { recordDeletedHistory, recordDeletedStaticHistory } from '../../core/sync/history-base.js'
import {
  selectAppliedSourceExists,
  selectFormerSourceReplicas,
  selectMinNodeChangeSeqAfter,
  selectPeerAckedSeqs,
  selectStaticLogRecord,
} from '../../core/system-catalog/index.js'
import { groupMemberIds } from '../coordinator/group-rules.js'
import { keepsCompactVersions, replicatesPages } from '../coordinator/page-record.js'
import { awaitsTakeover } from '../coordinator/takeover-rules.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { withReplicationLease } from '../node/pooled-writer.js'
import type { ReplicationEngine } from './engine.js'
import { historyOrigins } from './term-history.js'

const HOLDS_WHOLE_LOG = 0n

/**
 * Says which changes the other nodes of an engine's group need, so that the database can prune its change log.
 *
 * A primary keeps every change that it has yet to send to a replica or that the replica has yet to confirm, and every
 * change that a sync under way has to send after its copy. For a replica of a static topology that needs a change that
 * the primary has already deleted, the primary keeps the log only for the time that the replica has to take another
 * copy. A replica in coordinator mode keeps no change for another node, but it prunes only while it follows a primary
 * whose history it has reconciled, because its log decides what it has to discard or prove once the primary is gone. On
 * a group that copies pages only the primary prunes, and its replicas receive the shorter log with the pages.
 *
 * @param engine - The engine that writes to the database.
 * @returns The guard, which reads the engine's state each time that the database asks.
 * @internal
 */
export function replicatedChangeLog(engine: ReplicationEngine): ReplicatedChangeLog {
  return {
    nodeId: engine.nodeId,
    ready: () => canPrune(engine),
    keepsRowVersions: () => {
      const state = engine.coordinatorState
      return !replicatesPages(state) || (keepsCompactVersions(state) && engine.coordinatorAuthority)
    },
    boundary: async tx => lowerOf(engine.log.getLowestActiveSyncSeq(), await replicaBoundary(engine, tx)),
    beforeDelete: async (tx, through) => {
      if (!engine.isCoordinatorMode()) return recordDeletedStaticHistory(tx, through)
      if (replicatesPages(engine.coordinatorState)) return
      await recordDeletedHistory(tx, through, historyOrigins(engine))
    },
    ...(engine.usesDatabaseWriter
      ? {}
      : { write: work => withReplicationLease(engine.writerConn, conn => conn.transaction(work)) }),
  }
}

function canPrune(engine: ReplicationEngine): boolean {
  const { history, nodeId } = engine
  if (!engine.running || !history.active || engine.syncState.phase !== 'ready') return false
  if (!engine.isCoordinatorMode()) return true
  const state = engine.coordinatorState
  if (!state || state.pageUpgrade) return false
  if (state.repairingNodeIds.includes(nodeId) || state.faultedNodeIds.includes(nodeId)) return false
  if (engine.coordinatorAuthority) {
    if (history.termStartTerm !== state.primaryTerm || engine.inSync.restartProof) return false
    return !replicatesPages(state) || (!!engine.host?.liveLease && !state.drainingNodeIds.includes(nodeId))
  }
  const primary = state.currentPrimary?.nodeId
  return (
    !replicatesPages(state) &&
    primary !== undefined &&
    engine.config.transport.peers().has(primary) &&
    history.anchoredTerm === state.primaryTerm &&
    !history.reconciling &&
    !awaitsTakeover(state)
  )
}

async function replicaBoundary(engine: ReplicationEngine, tx: SQLiteConnection): Promise<bigint | null> {
  if (!engine.isCoordinatorMode()) {
    if (!engine.config.topology.canWrite()) return null
    return seqBeforeNextSent(tx, [engine.nodeId], await staticReplicaBoundary(engine, tx))
  }
  const state = engine.coordinatorState
  if (!state) return HOLDS_WHOLE_LOG
  if (!engine.coordinatorAuthority || replicatesPages(state)) return null
  return seqBeforeNextSent(tx, historyOrigins(engine), await groupReplicaBoundary(engine, state, tx))
}

async function seqBeforeNextSent(
  tx: SQLiteConnection,
  senders: readonly string[],
  confirmed: bigint | null,
): Promise<bigint | null> {
  if (confirmed === null) return null
  let next: bigint | null = null
  for (const id of senders) next = lowerOf(next, await selectMinNodeChangeSeqAfter(tx, CHANGES_TABLE, id, confirmed))
  return next === null ? null : next - 1n
}

async function groupReplicaBoundary(
  engine: ReplicationEngine,
  state: ReplicationGroupState,
  tx: SQLiteConnection,
): Promise<bigint | null> {
  const confirmed = await selectPeerAckedSeqs(tx)
  let boundary: bigint | null = null
  for (const id of groupMemberIds(state)) {
    if (id === engine.nodeId || state.faultedNodeIds.includes(id)) continue
    const seq = confirmed.get(id)
    if (seq !== undefined) boundary = lowerOf(boundary, reportedPosition(engine, id, seq))
    else if (
      state.inSyncNodeIds.includes(id) ||
      engine.liveNodeIds?.includes(id) ||
      engine.config.transport.peers().has(id)
    )
      return HOLDS_WHOLE_LOG
  }
  return boundary
}

async function staticReplicaBoundary(engine: ReplicationEngine, tx: SQLiteConnection): Promise<bigint | null> {
  const { topology, transport } = engine.config
  const confirmed = await selectPeerAckedSeqs(tx)
  const deletedThrough = (await selectStaticLogRecord(tx))?.deletedThrough ?? 0n
  const peers = transport.peers()
  const keptFor = (id: string, recorded: bigint) =>
    engine.senderLoop.missedHistory.keptAfter(id, reportedPosition(engine, id, recorded), deletedThrough, peers.has(id))
  let boundary: bigint | null = null
  for (const [id, peer] of peers) {
    if (!topology.shouldReplicateTo(id, peer.role)) continue
    boundary = lowerOf(boundary, keptFor(id, confirmed.get(id) ?? HOLDS_WHOLE_LOG))
  }
  const formerSources = topology.requiresConflictResolution() ? null : await selectFormerSourceReplicas(tx)
  for (const [id, seq] of confirmed) {
    if (peers.has(id)) continue
    const isReplica = !formerSources || formerSources.includes(id) || !(await selectAppliedSourceExists(tx, id))
    if (isReplica) boundary = lowerOf(boundary, keptFor(id, seq))
  }
  return boundary
}

function reportedPosition(engine: ReplicationEngine, peerId: string, recorded: bigint): bigint {
  const reported = engine.peerTracker.getPeerState(peerId)?.lastAckedSeq
  return reported !== undefined && reported < recorded ? reported : recorded
}

function lowerOf(a: bigint | null, b: bigint | null): bigint | null {
  if (a === null) return b
  return b !== null && b < a ? b : a
}
