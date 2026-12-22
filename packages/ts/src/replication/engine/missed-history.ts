import { randomUUID } from 'node:crypto'
import { computeChecksum } from '../../core/sync/checksum.js'
import {
  prepareInsertAppliedChange,
  selectMaxAppliedSourceSeq,
  selectStaticLogRecord,
  upsertStaticLogRecord,
} from '../../core/system-catalog/index.js'
import { ReplicationError } from '../errors.js'
import type { ReplicationBatch } from '../types.js'
import type { ReplicationEngine } from './engine.js'
import { startFullCopy } from './full-copy-restart.js'
import { positionReport } from './position-report.js'

interface PeerBehindLog {
  noticedAt: number
  since: number
  copiedThrough: bigint | null
}

/**
 * Tells the peers of a static topology that this node has deleted changes from its log that they have yet to receive.
 *
 * A primary keeps no change for a replica that has never confirmed one, such as a replica that followed another
 * primary, so its log can begin after the position that the replica needs. The node then sends the replica no changes,
 * because the replica would apply them and miss the deleted ones. It sends a batch without changes that begins and
 * ends at the last deleted one, which {@link receiveMissedHistory} answers.
 *
 * @internal
 */
export class MissedHistoryNotices {
  private readonly behind = new Map<string, PeerBehindLog>()

  constructor(private readonly engine: ReplicationEngine) {}

  /**
   * Allows the next notice to a peer at once, for a peer that has connected again.
   *
   * @param peerId - The peer's node ID.
   */
  forget(peerId: string): void {
    const peer = this.behind.get(peerId)
    if (peer) peer.noticedAt = 0
  }

  /**
   * Records that this node has sent a peer a full copy, so that {@link MissedHistoryNotices.keptAfter} keeps the
   * changes after the copy until the peer reports its position.
   *
   * @param peerId - The peer's node ID.
   * @param snapshotSeq - The position in this node's log that the copy holds.
   */
  copied(peerId: string, snapshotSeq: bigint): void {
    if (this.engine.isCoordinatorMode()) return
    this.behind.set(peerId, { noticedAt: 0, since: Date.now(), copiedThrough: snapshotSeq })
  }

  /**
   * Returns the position after which this node keeps its log for a peer. A peer that needs a change that this node has
   * already deleted can go on only from another copy, so the node keeps nothing for it once the peer has had
   * `catchUpDeadlineMs` to take one. Without that limit, a replica that cannot take a copy would make the log grow for
   * as long as the replica stays connected.
   *
   * @param peerId - The peer's node ID.
   * @param position - The position in this node's log that the peer has confirmed.
   * @param deletedThrough - The last change of this node that its log has lost.
   * @param connected - Whether the peer is connected.
   * @returns The position, or `null` when the node keeps no change for the peer.
   */
  keptAfter(peerId: string, position: bigint, deletedThrough: bigint, connected: boolean): bigint | null {
    if (position >= deletedThrough) return position
    const peer = this.behind.get(peerId)
    if (peer && Date.now() - peer.since >= this.engine.catchUpDeadlineMs) return null
    return peer?.copiedThrough ?? (connected ? position : null)
  }

  /**
   * Says whether a peer has missed a deleted change, and sends the peer a notice if so, once per acknowledgement
   * timeout. The caller reads the batch first, so that a prune between the two reads cannot hide a gap.
   *
   * @param peerId - The peer's node ID.
   * @param afterSeq - The position in this node's log up to which the peer has every change.
   * @param next - The next batch for the peer, or `null` when the log holds no further change.
   * @returns `true` when the peer needs a deleted change, so that the caller sends no batch.
   */
  async missedBy(peerId: string, afterSeq: bigint, next: ReplicationBatch | null): Promise<boolean> {
    const { engine } = this
    if (engine.isCoordinatorMode()) return false
    const deletedThrough =
      next?.fromSeq === afterSeq + 1n ? 0n : ((await selectStaticLogRecord(engine.writerConn))?.deletedThrough ?? 0n)
    if (deletedThrough <= afterSeq) {
      this.behind.delete(peerId)
      return false
    }
    const now = Date.now()
    const peer = this.behind.get(peerId) ?? { noticedAt: 0, since: now, copiedThrough: null }
    this.behind.set(peerId, peer)
    if (engine.running && now - peer.noticedAt >= engine.ackTimeoutMs) {
      peer.noticedAt = now
      this.send(peerId, deletedThrough)
    }
    return true
  }

  private send(peerId: string, deletedThrough: bigint): void {
    const { engine } = this
    const hlc = engine.hlc.now()
    const notice: ReplicationBatch = {
      sourceNodeId: engine.nodeId,
      batchId: randomUUID(),
      afterSeq: deletedThrough,
      fromSeq: deletedThrough,
      toSeq: deletedThrough,
      hlcRange: { min: hlc, max: hlc },
      changes: [],
      checksum: computeChecksum([]),
    }
    engine.config.transport.send(peerId, notice).catch((cause: unknown) => {
      const error = cause instanceof Error ? cause : new Error(String(cause))
      engine.emitError({ error, operation: 'transport-send', peerId, recoverable: true })
    })
  }
}

/**
 * Answers the notice of a node that has deleted changes from its log. A node that already holds the deleted changes
 * reports its position, from which the sender goes on. A replica that lacks them takes a full copy, unless it started
 * from a file that the application copied, in which case the application has to copy the file again.
 *
 * @param engine - The engine that received the notice.
 * @param notice - The batch without changes, whose `toSeq` is the last deleted change.
 * @param fromPeerId - The sender.
 * @returns A promise that settles once the node has reported its position or asked for the copy.
 * @throws {@link ReplicationError} when the node lacks the deleted changes and cannot take a full copy.
 * @internal
 */
export async function receiveMissedHistory(
  engine: ReplicationEngine,
  notice: ReplicationBatch,
  fromPeerId: string,
): Promise<void> {
  const applied = await engine.log.getLastAppliedSeq(fromPeerId)
  if (applied >= notice.toSeq) {
    await engine.config.transport.sendAck(fromPeerId, positionReport(engine, applied))
    return
  }
  const { topology } = engine.config
  if (engine.initialSync && engine.tracker && !topology.canWrite() && !topology.requiresConflictResolution()) {
    await startFullCopy(engine)
    return
  }
  const error = new ReplicationError(
    `Node '${fromPeerId}' has deleted changes that this node has yet to receive, up to sequence ${notice.toSeq} of its change log, while this node holds them up to ${applied}. Copy the database file of '${fromPeerId}' to this node again, or start this node as a replica with initialSync on`,
  )
  engine.syncState.error = error.message
  throw error
}

/**
 * Records that a change log belongs to this node, as the engine of a static topology starts. In a file that the
 * application copied from another node, the node first records the position in the other node's log that the copy
 * reached, so that it resumes from there and the other node keeps every later change for it.
 *
 * @param engine - The engine that starts, on a database that holds the replication tables.
 * @returns A promise that settles once the database holds the record.
 * @internal
 */
export async function claimStaticLog(engine: ReplicationEngine): Promise<void> {
  if (engine.isCoordinatorMode()) return
  const { nodeId, writerConn } = engine
  if ((await selectStaticLogRecord(writerConn))?.nodeId === nodeId) return
  const copiedThrough = engine.resumeFromSeq ?? (await engine.log.getPosition())
  await writerConn.transaction(async tx => {
    const record = await selectStaticLogRecord(tx)
    const copiedFrom = record?.nodeId ?? null
    if (copiedFrom !== null && copiedThrough > (await selectMaxAppliedSourceSeq(tx, copiedFrom))) {
      const recordApplied = await prepareInsertAppliedChange(tx)
      await recordApplied.run(copiedFrom, copiedThrough.toString(), Date.now() / 1000)
    }
    await upsertStaticLogRecord(tx, {
      nodeId,
      deletedThrough: copiedFrom === null ? (record?.deletedThrough ?? 0n) : 0n,
    })
  })
}
