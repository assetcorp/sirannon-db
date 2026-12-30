import { randomBytes } from 'node:crypto'
import { type PageImage, type PagePosition, replicationPages } from '../../core/driver/pages.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { DEFAULT_MAX_CHANGE_BYTES } from '../../core/sync/change-bytes.js'
import { upsertMaxAssignedChangeSeq } from '../../core/system-catalog/changes-table.js'
import { insertPageCommit, selectPageCommit } from '../../core/system-catalog/page-commits-table.js'
import { framePageCommit, pagePrefixBytes } from '../../transport/grpc/group-message-size.js'
import type { GroupTransport } from '../../transport/grpc/group-transport.js'
import { groupMemberIds, majorityOf } from '../coordinator/group-rules.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { DEFAULT_WRITE_CONCERN_TIMEOUT_MS } from '../engine/constants.js'
import { throwNotCurrentPrimary } from '../engine/coordinator-authority.js'
import { handleCoordinatorAckProgress } from '../engine/coordinator-membership.js'
import { creditsAcknowledgement } from '../engine/copy-proof.js'
import type { ReplicationEngine } from '../engine/engine.js'
import type { PrimarySchemaWrite } from '../engine/primary-schema.js'
import { reportEngineError } from '../engine/report-error.js'
import { noteRestartReport } from '../engine/restart-proof.js'
import { ReplicationError, WriteConcernError } from '../errors.js'
import { commitHooks } from '../node/pooled-writer.js'
import type { ReplicationAck } from '../types.js'
import { type Commit, CopyLog, commitParts, type Follower, type Point } from './copy-log.js'
import { includesReport } from './position-reports.js'

function positionOf({ commitId, sequence, order, time }: Point): Point {
  return { commitId, sequence, order, time }
}

export class PageHistory {
  readonly copies = new CopyLog()
  readonly peers = new Map<string, Follower>()
  private readonly commits: Commit[] = []
  private readonly targets = new WeakMap<PrimarySchemaWrite, Point>()
  private writes?: PrimarySchemaWrite[]
  origin?: Point
  private resumeFloor = 0
  private confirmed = 0
  private serial?: number
  private retained = 0
  private writer?: SQLiteConnection
  current?: Point
  sequenceFloor = 0n

  constructor(
    readonly engine: ReplicationEngine,
    readonly transport: GroupTransport,
  ) {}

  reset(position?: PagePosition, serial?: number) {
    this.copies.clear()
    this.peers.clear()
    this.commits.length = 0
    this.retained = 0
    this.writer = undefined
    this.current = position && { commitId: position.commitId, sequence: position.sequence, order: 0, time: Date.now() }
    this.origin = this.current
    this.serial = serial
    this.resumeFloor = 0
    this.confirmed = 0
    this.engine.peerTracker.restartProgress(position?.sequence ?? 0n)
  }

  advance(commitId: string, sequence: bigint) {
    this.current = this.origin = { commitId, sequence, order: 0, time: Date.now() }
  }

  bind(term: bigint) {
    const { engine } = this
    const check = () => {
      const state = engine.coordinatorState
      if (
        !engine.running ||
        !engine.coordinatorAuthority ||
        !engine.host?.liveLease ||
        state?.primaryTerm !== term ||
        engine.inSync.restartProof ||
        state.pageUpgrade ||
        engine.history.termStartTerm !== term ||
        !this.current
      )
        throwNotCurrentPrimary(engine)
      return this.current
    }
    commitHooks.set(engine.writerConn, async (conn, transaction) => {
      const previous = check()
      if (this.writer !== conn) {
        this.serial = (await replicationPages(conn, { kind: 'enable' })).serial
        this.writer = conn
        check()
      }
      const writes: PrimarySchemaWrite[] = []
      const commitId = randomBytes(16).toString('hex')
      let sequence = previous.sequence
      this.writes = writes
      try {
        const value = await transaction(async tx => {
          check()
          if (this.sequenceFloor > previous.sequence) await upsertMaxAssignedChangeSeq(tx, this.sequenceFloor)
          sequence = await insertPageCommit(tx, commitId)
          if (sequence < previous.sequence) throw new ReplicationError('The page commit would lower the sequence')
          check()
        })
        const point = { commitId, sequence, order: previous.order + 1, time: Date.now() }
        try {
          const image = await replicationPages(conn, {
            kind: 'capture',
            prefixBytes: pagePrefixBytes(this.transport.group),
          })
          if (check() !== previous) throwNotCurrentPrimary(engine)
          if (this.serial !== undefined && image.serial !== (this.serial + 1) >>> 0)
            throw new ReplicationError('SQLite committed outside the replication writer')
          this.serial = image.serial
          this.commits.push({ ...point, previousId: previous.commitId, image })
          this.retained += image.data.buffer.byteLength
          this.trim()
        } catch (error) {
          if (check() !== previous) throwNotCurrentPrimary(engine)
          this.copies.clear()
          this.commits.length = 0
          this.retained = 0
          this.writer = undefined
          this.peers.clear()
          this.current = this.origin = point
          for (const id of this.transport.peers().keys()) this.reopen(id)
          reportEngineError(engine, error, 'page-capture', true)
        }
        this.current = point
        engine.lastLocalSeq = engine.lastSentSeq = sequence
        for (const write of writes) this.targets.set(write, point)
        for (const id of this.peers.keys()) this.send(id)
        return value
      } finally {
        this.writes = undefined
      }
    })
  }

  include(write: PrimarySchemaWrite) {
    if (!this.writes) throw new ReplicationError('The primary has no open page transaction')
    this.writes.push(write)
  }

  compact(previous: Point, commitId: string, image: PageImage, prepared: ReadonlyMap<string, string>) {
    if (this.current !== previous) throw new ReplicationError('The primary changed during replacement')
    const point = { commitId, sequence: previous.sequence, time: Date.now(), order: previous.order + 1 }
    this.writer = undefined
    for (const id of this.copies.readers.keys()) if (!prepared.has(id)) this.copies.release(id)
    this.current = point
    this.resumeFloor = point.order
    this.commits.push({ ...point, previousId: previous.commitId, image, compact: true })
    this.retained += image.data.buffer.byteLength
    this.trim()
    for (const id of this.transport.peers().keys()) {
      if (prepared.has(id) && this.transport.remoteIds.get(id) === prepared.get(id)) this.send(id)
      else this.reopen(id)
    }
  }

  private trim(state?: ReplicationGroupState) {
    let through = 0
    if (state && this.current) {
      through = this.current.order
      for (const id of groupMemberIds(state)) {
        if (id !== this.engine.nodeId) through = Math.min(through, this.peers.get(id)?.credited?.order ?? 0)
      }
    }
    while (this.commits.length) {
      const overLimit = this.commits.length > this.engine.maxPendingBatches || this.retained > DEFAULT_MAX_CHANGE_BYTES
      if (this.commits[0].order > through && (!overLimit || this.commits.length === 1)) break
      const removed = this.commits.shift()
      if (!removed) break
      this.copies.keep(removed, this.engine.database.path, removed.order > through ? this.peers : undefined)
      this.retained -= removed.image.data.buffer.byteLength
      this.origin = positionOf(removed)
    }
  }

  async contains(id: string, sequence: bigint) {
    if (!this.current || sequence > this.current.sequence) return false
    if (this.lookup(id, sequence)) return true
    return (await selectPageCommit(this.engine.writerConn, id))?.sequence === sequence
  }

  lookup(id: string, sequence: bigint): Point | undefined {
    const point = this.origin?.commitId === id ? this.origin : this.commits.find(c => c.commitId === id)
    if (point?.sequence !== sequence || point.order < this.resumeFloor) return
    return point
  }

  offer(id: string, position: PagePosition, snapshot: boolean) {
    const opening = this.transport.remoteIds.get(id)
    const pinned = snapshot && this.copies.readers.get(id)
    const offered =
      pinned && pinned.commitId === position.commitId && pinned.sequence === position.sequence
        ? pinned
        : this.lookup(position.commitId, position.sequence)
    if (!opening || !offered || !this.transport.admitted(id)) throw new ReplicationError('The copy is out of date')
    this.engine.peerTracker.forgetConnectionAcks(id)
    this.peers.set(id, {
      opening,
      offered: positionOf(offered),
      snapshot,
      sending: false,
      pending: [],
      progress: Date.now(),
    })
  }

  private reopen(id: string) {
    this.copies.release(id)
    this.peers.delete(id)
    this.engine.peerTracker.forgetConnectionAcks(id)
    void this.transport.refusePeer(id, new ReplicationError('The replica needs a fresh position'))
  }

  private live(id: string, peer: Follower) {
    return (
      this.peers.get(id) === peer &&
      this.transport.admitted(id) &&
      this.transport.remoteIds.get(id) === peer.opening &&
      this.engine.coordinatorAuthority &&
      this.engine.host?.peerLease(this.engine, id) !== undefined
    )
  }

  receiveAck(peer: string, ack: ReplicationAck) {
    const state = this.engine.coordinatorState
    if (
      !ack.commitId ||
      !/^[0-9a-f]{32}$/.test(ack.commitId) ||
      ack.ackedSeq < 0n ||
      !state ||
      ack.primaryTerm !== state.primaryTerm ||
      ack.nodeId !== peer ||
      ack.groupId !== state.groupId ||
      !this.transport.admitted(peer)
    )
      return
    const proof = this.engine.inSync.restartProof
    if (proof && !ack.batchId) {
      const opening = this.transport.remoteIds.get(peer)
      const lease = this.engine.host?.peerLease(this.engine, peer)
      if (!opening || !lease) return
      void includesReport(this, state, ack.commitId, ack.ackedSeq)
        .then(holds => {
          if (
            this.engine.inSync.restartProof !== proof ||
            state.primaryTerm !== this.engine.coordinatorState?.primaryTerm ||
            this.transport.remoteIds.get(peer) !== opening ||
            this.engine.host?.peerLease(this.engine, peer) !== lease
          )
            return
          return noteRestartReport(this.engine, peer, holds ? ack.ackedSeq : null)
        })
        .catch(error => reportEngineError(this.engine, error, 'page-restart', true))
      return
    }
    this.ack(peer, ack)
  }

  private ack(id: string, ack: ReplicationAck) {
    const peer = this.peers.get(id)
    const state = this.engine.coordinatorState
    if (
      !peer ||
      !state ||
      !this.live(id, peer) ||
      ack.nodeId !== id ||
      ack.groupId !== state.groupId ||
      ack.primaryTerm !== state.primaryTerm ||
      !ack.commitId ||
      (ack.batchId && ack.batchId !== ack.commitId)
    )
      return
    if (
      !ack.batchId &&
      peer.credited &&
      peer.pending.length &&
      ack.commitId === peer.credited.commitId &&
      ack.ackedSeq === peer.credited.sequence
    )
      return this.reopen(id)
    const position =
      peer.offered.commitId === ack.commitId
        ? peer.offered
        : peer.pending.find(entry => entry.commitId === ack.commitId)
    if (!position || position.sequence !== ack.ackedSeq || !creditsAcknowledgement(this.engine, ack)) return
    if (!peer.credited && ack.batchId) return
    if (peer.credited && position.order < peer.credited.order) return
    peer.progress = Date.now()
    peer.credited = position
    if (this.origin && position.order >= this.origin.order) this.copies.release(id)
    while (peer.pending[0] && peer.pending[0].order <= position.order) peer.pending.shift()
    this.trim(state)
    this.engine.peerTracker.onAckReceived(id, position.sequence)
    this.engine.peerTracker.recheckWaiters()
    if (position === this.current || position.order >= this.confirmed)
      void handleCoordinatorAckProgress(this.engine, id, position.sequence).catch(error =>
        reportEngineError(this.engine, error, 'page-admission', true),
      )
    this.send(id)
  }

  send(id: string) {
    const peer = this.peers.get(id)
    if (!peer?.credited || peer.sending || (peer.pending.at(-1) ?? peer.credited).order === this.current?.order) return
    if (!this.live(id, peer)) return
    peer.sending = true
    void this.pump(id, peer)
      .catch(error => {
        if (this.peers.get(id) === peer) this.reopen(id)
        reportEngineError(this.engine, error, 'send-pages', true)
      })
      .finally(() => {
        peer.sending = false
      })
  }

  private async pump(id: string, peer: Follower) {
    const term = this.engine.coordinatorState?.primaryTerm
    while (term && this.live(id, peer) && peer.credited && peer.pending.length < this.engine.maxPendingBatches) {
      const after = peer.pending.at(-1) ?? peer.credited
      if (after.order === this.current?.order) return
      const next =
        this.commits.find(c => c.previousId === after.commitId) ?? (await this.copies.next(id, after.commitId))
      if (!this.live(id, peer) || term !== this.engine.coordinatorState?.primaryTerm) return
      if (!next) return this.reopen(id)
      for (const part of commitParts(next, this.transport, term)) {
        if (!this.live(id, peer) || term !== this.engine.coordinatorState?.primaryTerm) return
        if (part.last) {
          if (part.partIndex === 0n && !next.part) {
            if (!next.compact) framePageCommit(part)
            next.part = part
          }
          if (!peer.pending.length) peer.progress = Date.now()
          peer.pending.push(positionOf(next))
        }
        if (next.compact) await this.transport.sendCompact(id, { compactCommit: part })
        else await this.transport.sendPage(id, part)
      }
    }
  }

  holds(id: string, order: number) {
    const peer = this.peers.get(id)
    return id === this.engine.nodeId || !!(peer?.credited && peer.credited.order >= order && this.live(id, peer))
  }

  canAdmit(id: string) {
    return this.holds(id, this.confirmed)
  }

  checkProgress() {
    const now = Date.now()
    for (const [id, peer] of this.peers) {
      const timeout = peer.snapshot && !peer.credited ? this.engine.maxSyncDurationMs : this.engine.ackTimeoutMs
      if ((!peer.credited || peer.pending.length) && now - peer.progress >= timeout) this.reopen(id)
      else this.send(id)
    }
  }

  overdue(id: string, cutoff: number) {
    if (this.origin && this.origin.time <= cutoff && !this.holds(id, this.origin.order)) return true
    for (let i = this.commits.length - 1; i >= 0; i--) {
      const due = this.commits[i]
      if (due.time <= cutoff) return !this.holds(id, due.order)
    }
    return false
  }

  private enough(state: ReplicationGroupState, point: Point, all: boolean) {
    const voters = state.votingDataBearingNodeIds
    const holders = new Set([this.engine.nodeId, ...state.inSyncNodeIds])
    if (voters.filter(id => holders.has(id)).length < majorityOf(voters.length)) return false
    for (const id of this.engine.inSync.pendingAdmissions.keys()) holders.add(id)
    if (all) for (const id of voters) if (!state.drainingNodeIds.includes(id)) holders.add(id)
    return [...holders].every(id => this.holds(id, point.order))
  }

  async wait(write: PrimarySchemaWrite, all: boolean, timeout = DEFAULT_WRITE_CONCERN_TIMEOUT_MS) {
    const target = this.targets.get(write)
    if (!target) throw new WriteConcernError('No page commit holds this write')
    await this.engine.peerTracker.waitUntil(
      () => {
        const state = write.currentPrimaryState
        if (!state) return true
        if (!this.enough(state, target, all)) return false
        this.confirmed = Math.max(this.confirmed, target.order)
        this.engine.inSync.acknowledgedSeq =
          target.sequence > this.engine.inSync.acknowledgedSeq ? target.sequence : this.engine.inSync.acknowledgedSeq
        return true
      },
      timeout,
      'Timed out waiting for the replicas to save the page commit',
    )
    if (!write.currentPrimaryState) throwNotCurrentPrimary(this.engine)
  }
}
