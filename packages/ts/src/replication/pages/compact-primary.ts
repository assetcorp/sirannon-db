import { randomBytes } from 'node:crypto'
import { open } from 'node:fs/promises'
import { CompactionError } from '../../core/compaction/errors.js'
import { type PageImage, type PagePosition, replicationPages } from '../../core/driver/pages.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import type { PageCompaction } from '../../core/replication-engines.js'
import { selectUserTriggers } from '../../core/system-catalog/index.js'
import { insertPageCommit, selectPageCommit } from '../../core/system-catalog/page-commits-table.js'
import type { SyncAckPayload } from '../../transport/grpc/generated/replication.js'
import { PageEncoder } from '../../transport/grpc/page-transfer.js'
import { verifyPrimaryAuthority } from '../engine/coordinator-authority.js'
import { assertReadyPhase } from '../engine/data-api.js'
import { ReplicationError } from '../errors.js'
import type { Point } from './copy-log.js'
import type { PageGroup } from './group.js'
import { recordCommitVersion } from './position-reports.js'
import { SnapshotWindow } from './snapshot-window.js'
import { readSnapshot, SNAPSHOT_FLUSH_BYTES, type StagedImage } from './staging.js'

export const COMPACT_WINDOW = 8
const EXPORT_FLUSH_INTERVAL_MS = 50

function abort(message: string): never {
  throw new CompactionError(message, 'COMPACTION_ABORTED')
}

export class PrimaryCompaction implements PageCompaction {
  private readonly id = randomBytes(16).toString('hex')
  private readonly peers = new Map<string, string>()
  private readonly windows = new Map<string, SnapshotWindow>()
  private readonly epoch: Int32Array
  private readonly term: bigint
  readonly exportBytesPerSecond: number
  private readonly lease
  private position?: PagePosition
  private previous?: Point
  private final?: PageImage
  private serial?: number
  private closed = false
  private published = false
  private closeExport?: () => Promise<void>

  constructor(
    private readonly group: PageGroup,
    private readonly release: () => void,
  ) {
    this.epoch = group.epoch
    this.term = group.engine.coordinatorState?.primaryTerm ?? 0n
    this.lease = group.engine.host?.liveLease
    this.exportBytesPerSecond = group.engine.copyRates.compaction
  }

  private check() {
    const { engine, transport } = this.group
    const state = engine.coordinatorState
    if (
      this.closed ||
      !engine.running ||
      !this.lease ||
      this.lease !== engine.host?.liveLease ||
      this.epoch !== this.group.epoch ||
      !engine.coordinatorAuthority ||
      state?.primaryTerm !== this.term ||
      state.currentPrimary?.nodeId !== engine.nodeId ||
      engine.history.termStartTerm !== this.term
    )
      abort('The primary changed during compaction')
    for (const [peer, opening] of this.peers) {
      this.group.check(peer, this.term, true)
      if (transport.remoteIds.get(peer) !== opening) abort('A replica reconnected during compaction')
    }
    return state
  }

  async verify() {
    const { engine, history, transport } = this.group
    await verifyPrimaryAuthority(engine)
    const state = this.check()
    assertReadyPhase(engine, 'accept operations')
    const members = new Set([...state.inSyncNodeIds, ...engine.inSync.pendingAdmissions.keys()])
    for (const [peer, follower] of history.peers) if (follower.credited) members.add(peer)
    for (const peer of members) {
      if (peer === engine.nodeId) continue
      const follower = history.peers.get(peer)
      if (!transport.compactPeers.has(peer) || !follower?.credited || (this.position && !this.peers.has(peer)))
        abort('Every in-sync replica must support live compaction and stay connected')
      this.peers.set(peer, follower.opening)
    }
    if (!this.position && (await selectUserTriggers(engine.writerConn)).length)
      await engine.localExecutor.executeTransactionLocally(async () => undefined, {
        writeConcern: { level: 'majority' },
      })
    this.check()
  }

  acknowledge(peer: string, ack: SyncAckPayload) {
    const window = this.windows.get(peer)
    if (window && ack.joinerNodeId === peer && ack.requestId === window.id && ack.primaryTerm === this.term)
      window.acknowledge(ack)
  }

  disconnect(peer?: string) {
    if (peer && !this.peers.has(peer)) return
    this.closed = true
    this.group.engine.peerTracker.recheckWaiters()
    for (const window of this.windows.values()) window.close()
  }

  cancel() {
    this.release()
    this.disconnect()
    const { transport } = this.group
    if (this.epoch !== this.group.epoch || this.published) return
    for (const [peer, opening] of this.peers) {
      if (transport.remoteIds.get(peer) !== opening) continue
      void transport
        .sendCompact(peer, {
          compactCancel: { groupId: transport.group, primaryTerm: this.term, requestId: this.id },
        })
        .catch(() => undefined)
    }
  }

  private transfer(requestId: string, previousId: string) {
    const { engine, transport } = this.group
    let encoder: PageEncoder | undefined
    return async (position: Omit<StagedImage, 'data'>, data: Uint8Array, last: boolean) => {
      this.check()
      if (!encoder) {
        const header = { ...position, requestId, previousId, primaryTerm: this.term, groupId: transport.group }
        encoder = new PageEncoder(header, transport.sizeLimit)
        for (const peer of this.peers.keys())
          this.windows.set(
            peer,
            new SnapshotWindow(
              requestId || position.commitId,
              peer,
              this.group,
              Math.min(engine.maxPendingBatches, COMPACT_WINDOW),
              true,
              engine.copyRates.compaction,
            ),
          )
      }
      for (const part of encoder.parts(data, last)) {
        this.check()
        await Promise.all([...this.windows.values()].map(window => window.send(part)))
      }
      if (last) this.windows.clear()
    }
  }

  async beginExport(path: string) {
    const file = await open(path, 'wx', 0o600)
    let flushed = 0
    let pending: Promise<void> | undefined
    const flush = async () => {
      const { size } = await file.stat()
      if (size - flushed < SNAPSHOT_FLUSH_BYTES) return
      await file.datasync()
      flushed = size
    }
    const timer = setInterval(() => {
      if (pending) return
      pending = flush()
      void pending.then(
        () => {
          pending = undefined
        },
        () => clearInterval(timer),
      )
    }, EXPORT_FLUSH_INTERVAL_MS)
    this.closeExport = async () => {
      clearInterval(timer)
      try {
        await pending
      } finally {
        await file.close()
      }
    }
  }

  async endExport() {
    const close = this.closeExport
    this.closeExport = undefined
    await close?.()
  }

  async stage(path: string, target: SQLiteConnection) {
    this.check()
    this.serial = (await replicationPages(target, { kind: 'enable' })).serial
    if (!this.peers.size) {
      this.position = (await selectPageCommit(target)) ?? abort('The compacted file has no page history')
      return
    }
    const reader = await this.group.engine.database.openReplicationSnapshot(path, true)
    try {
      this.position = await reader.transaction(tx => readSnapshot(tx, this.transfer(this.id, '')))
    } finally {
      await reader.close()
    }
  }

  private async delta(target: SQLiteConnection) {
    const image = await replicationPages(target, { kind: 'capture', prefixBytes: 0 })
    if (this.serial === undefined || image.serial !== (this.serial + 1) >>> 0)
      abort('The compacted file has an unexpected commit')
    this.serial = image.serial
    return image
  }

  async catchUp(target: SQLiteConnection) {
    this.check()
    const position = await selectPageCommit(target)
    if (!position || !this.position) abort('The compacted file has no page history')
    if (position.commitId === this.position.commitId) return
    const { pageSize, databasePages, data } = await this.delta(target)
    if (!this.peers.size) {
      this.position = position
      return
    }
    await this.transfer('', this.position.commitId)({ ...position, pageSize, databasePages }, data, true)
    this.position = position
  }

  async prepare(target: SQLiteConnection) {
    await recordCommitVersion(target, this.check())
    const previous = this.group.history.current
    const copied = await selectPageCommit(target)
    if (
      !previous ||
      copied?.commitId !== previous.commitId ||
      copied.sequence !== previous.sequence ||
      (await insertPageCommit(target, this.id)) !== previous.sequence
    )
      abort('The compacted file does not include every live commit')
    this.previous = previous
  }

  async capture(target: SQLiteConnection) {
    this.final = await this.delta(target)
  }

  async installed() {
    if (!this.previous || !this.final) abort('The replacement lacks its final commit')
    this.published = true
    if (this.epoch !== this.group.epoch) throw new ReplicationError('The primary changed after replacement')
    this.group.history.compact(this.previous, this.id, this.final, this.peers)
    for (const id of [this.group.engine.nodeId, ...this.peers.keys()]) this.group.retention.noteInstall(id, this.id)
    await this.group.installation.record(this.id, this.id)
  }

  async wait() {
    const { engine, history } = this.group
    if (!this.previous) throw new ReplicationError('The primary lost the replacement position')
    const order = this.previous.order + 1
    await engine.peerTracker.waitUntil(
      () => this.closed || [...this.peers.keys()].every(id => history.holds(id, order)),
      engine.ackTimeoutMs,
      'The primary compacted its file but a replica did not confirm the replacement',
    )
    if (this.closed) throw new ReplicationError('A replica disconnected after the primary replaced its file')
    this.check()
    this.release()
  }
}
