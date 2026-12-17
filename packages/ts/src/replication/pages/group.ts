import { type PagePosition, replicationPages } from '../../core/driver/pages.js'
import { selectMaxAssignedChangeSeq } from '../../core/system-catalog/changes-table.js'
import { selectMetaValue } from '../../core/system-catalog/meta-table.js'
import { selectPageCommit } from '../../core/system-catalog/page-commits-table.js'
import type { PagePart } from '../../transport/grpc/generated/replication.js'
import type { GroupTransport } from '../../transport/grpc/group-transport.js'
import { PageDecoder } from '../../transport/grpc/page-transfer.js'
import { PAGE_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import { awaitsTakeover } from '../coordinator/takeover-rules.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { reconcileInSyncSet } from '../engine/coordinator-membership.js'
import type { ReplicationEngine } from '../engine/engine.js'
import { removeLaggingReplicas } from '../engine/in-sync-lag.js'
import { updateInSyncSetFromCurrent } from '../engine/in-sync-updates.js'
import { applyRegistryMigrations } from '../engine/replicated-migrations.js'
import { reportEngineError } from '../engine/report-error.js'
import { checkRestartProof, noteRestartReport } from '../engine/restart-proof.js'
import { recoverHlcFromDurableState } from '../engine/startup.js'
import { reportFromOutsideInSyncSet } from '../engine/takeover.js'
import { ReplicationError } from '../errors.js'
import { commitHooks, withReplicationLease } from '../node/pooled-writer.js'
import type { ReplicationAck } from '../types.js'
import { PageCopies } from './copies.js'
import { PageHistory } from './history.js'
import { pageGroups } from './registry.js'
import { IncomingPages, PageFile, type StagedImage } from './staging.js'

import { PAGE_BASE, PageUpgrade } from './upgrade.js'

export class PageGroup {
  readonly history: PageHistory
  readonly copies = new PageCopies(this)
  private incoming?: IncomingPages
  readonly upgrade = new PageUpgrade(this)
  private observed?: string
  epoch = new Int32Array(new SharedArrayBuffer(4))
  private term?: bigint
  private pending?: string
  private busy = false
  private scheduled = false
  private installing = Promise.resolve()
  private ready = false
  joined = false

  constructor(
    readonly engine: ReplicationEngine,
    readonly transport: GroupTransport,
  ) {
    this.history = new PageHistory(engine, transport)
    pageGroups.set(engine, this)
  }

  active() {
    return (this.engine.coordinatorState?.featureLevel ?? 0) >= PAGE_FEATURE_LEVEL
  }

  check(peer: string, term?: bigint, primary = false) {
    const { engine, transport } = this
    const state = engine.coordinatorState
    if (
      !engine.running ||
      !state ||
      !engine.host?.liveLease ||
      !transport.admitted(peer) ||
      !engine.host.peerLease(engine, peer) ||
      (term !== undefined && state.primaryTerm !== term) ||
      state.currentPrimary?.nodeId !== (primary ? engine.nodeId : peer) ||
      (primary && !engine.coordinatorAuthority) ||
      (!state.pageUpgrade && !this.active()) ||
      transport.peers().get(peer)?.encrypted !== transport.localEncrypted
    )
      throw new ReplicationError('The page transfer lost its group or primary')
    return state
  }

  changed() {
    const state = this.engine.coordinatorState
    if (!state?.pageUpgrade && !this.active() && !this.pending && this.term === undefined) return false
    this.transport.pages = this
    if (this.term !== state?.primaryTerm || this.observed !== state?.pageUpgrade?.id) {
      this.observed = state?.pageUpgrade?.id
      this.pending = this.observed ?? this.pending
      this.cancel()
      this.ready = false
      this.engine.syncState.phase = 'pending'
      this.engine.history.termStartTerm = null
      this.term = state?.primaryTerm
      this.transport.localPrimaryTerm = this.term
    }
    if (this.engine.history.active) this.tick()
    return true
  }

  private cancel() {
    Atomics.store(this.epoch, 0, 1)
    this.epoch = new Int32Array(new SharedArrayBuffer(4))
    this.joined = false
    this.history.peers.clear()
    for (const id of this.transport.peers().keys()) this.copies.close(id)
    void this.incoming?.cancel()
    this.incoming = undefined
    commitHooks.delete(this.engine.writerConn)
  }

  stop() {
    this.cancel()
    this.transport.pages = undefined
    pageGroups.delete(this.engine)
  }

  disconnected(peer: string) {
    this.copies.close(peer)
    this.history.peers.delete(peer)
    if (peer !== this.engine.coordinatorState?.currentPrimary?.nodeId) return
    this.cancel()
  }

  tick() {
    if (!this.engine.running) return
    if (this.busy) {
      this.scheduled = true
      return
    }
    this.scheduled = false
    this.busy = true
    void this.reconcile()
      .catch(error => reportEngineError(this.engine, error, 'page-replication', true))
      .finally(() => {
        this.busy = false
        if (this.scheduled) this.tick()
      })
  }

  private async reconcile() {
    const { engine, transport } = this
    const state = engine.coordinatorState
    const peer = state?.currentPrimary?.nodeId
    if (!state || !engine.host?.liveLease) return
    if (state.pageUpgrade) {
      this.pending = state.pageUpgrade.id
      await engine.senderLoop.stop()
      return this.upgrade.prepare(state, state.pageUpgrade)
    }
    if (!this.active()) {
      if (this.pending) {
        await new PageFile(engine.database.path, this.pending).remove()
        this.pending = this.term = undefined
        this.transport.pages = undefined
        engine.syncState.phase = 'ready'
        engine.senderLoop.start()
      }
      return
    }
    if (!this.ready) {
      await engine.senderLoop.stop()
      await this.activate(state)
      if (state.primaryTerm !== engine.coordinatorState?.primaryTerm || !engine.running) return
      this.ready = true
      this.pending = undefined
    }
    if (engine.inSync.restartProof) return checkRestartProof(engine)
    if (awaitsTakeover(state)) return reportFromOutsideInSyncSet(engine)
    if (!peer) return
    if (peer === engine.nodeId) {
      if (engine.history.termStartTerm !== state.primaryTerm) await this.promote(state)
      this.history.checkProgress()
      await applyRegistryMigrations(engine)
      await reconcileInSyncSet(engine)
      await removeLaggingReplicas(engine)
    } else if (transport.admitted(peer) && !this.joined) {
      if (this.history.current) await this.report(peer)
      await this.copies.join(peer)
    }
  }

  private async promote(state: ReplicationGroupState) {
    const { engine, history } = this
    const current = history.current
    if (
      !current ||
      !state.durabilityCommitId ||
      !(await history.contains(state.durabilityCommitId, state.durabilityPointSeq)) ||
      !engine.coordinatorAuthority ||
      state.inSyncSessionLeases?.[engine.nodeId] !== engine.host?.liveLease
    )
      throw new ReplicationError('The primary lacks a verified page position')
    await recoverHlcFromDurableState(engine)
    await updateInSyncSetFromCurrent(engine, {
      purpose: 'the first page commit of the term',
      known: state,
      primaryTerm: state.primaryTerm,
      change: base =>
        base.durabilityCommitId === current.commitId && base.durabilityPointSeq === current.sequence
          ? null
          : {
              inSyncNodeIds: base.inSyncNodeIds,
              durabilityPointSeq: current.sequence,
              durabilityCommitId: current.commitId,
            },
    })
    if (!engine.coordinatorAuthority || state.primaryTerm !== engine.coordinatorState?.primaryTerm) return
    engine.history.termStartTerm = engine.history.anchoredTerm = state.primaryTerm
    engine.history.termStartSeq = engine.history.assignedBeforeTerm = current.sequence
    engine.inSync.acknowledgedSeq = current.sequence
    history.bind(state.primaryTerm)
    engine.syncState.phase = 'ready'
  }

  private async activate(state: ReplicationGroupState) {
    const { engine } = this
    const id = state.pageSnapshotId
    if (!id) throw new ReplicationError('The coordinator has no page snapshot')
    const file = new PageFile(engine.database.path, id)
    const saved = await file.recover()
    const base = await selectMetaValue(engine.writerConn, PAGE_BASE)
    if (saved && base !== id) {
      if (saved.commitId !== id) throw new ReplicationError('The staged file belongs to another upgrade')
      await this.replace(saved, id)
    } else if (base === id) {
      const current = await withReplicationLease(engine.writerConn, async conn => {
        const { serial } = await replicationPages(conn, { kind: 'enable' })
        const position = await selectPageCommit(conn)
        const sequence = await selectMaxAssignedChangeSeq(conn)
        if (!position || position.sequence !== sequence) throw new ReplicationError('Invalid page commit')
        return { ...position, serial }
      })
      this.installed(current, current.serial)
    } else this.history.reset()
    if (saved) await file.remove()
  }

  private installed(position: PagePosition, serial?: number) {
    const { engine } = this
    this.history.reset(position, serial)
    engine.lastSentSeq = engine.lastLocalSeq = position.sequence
    const id = engine.coordinatorState?.currentPrimary?.nodeId
    if (id && id !== engine.nodeId) engine.appliedSeqByPeer.set(id, position.sequence)
  }

  async replace(image: StagedImage, requestId: string, peer?: string, term?: bigint) {
    const { engine } = this
    const epoch = this.epoch
    await engine.database.installReplicationSnapshot(() =>
      withReplicationLease(engine.writerConn, async conn => {
        if (peer) this.check(peer, term)
        await new PageFile(engine.database.path).snapshot(conn, true, this.history.current?.commitId ?? image.commitId)
        if (peer) this.check(peer, term)
        await replicationPages(conn, { ...image, kind: 'install', previousId: '', cancelled: epoch })
        this.installed(image)
        engine.history.copyRequestId = requestId
      }),
    )
  }

  snapshot(peer: string, part: PagePart) {
    return this.copies.receive(peer, part)
  }

  closed(peer: string, id: string, interrupted: boolean) {
    this.copies.close(peer, id, interrupted)
  }

  async commit(peer: string, part: PagePart) {
    this.check(peer, part.primaryTerm)
    if (!this.joined || !this.ready) throw new ReplicationError('The replica has no verified base')
    const epoch = this.epoch
    const single = part.last && part.partIndex === 0n && !this.incoming
    if (single) new PageDecoder(part).accept(part)
    else this.incoming ??= new IncomingPages(this.engine.database.path, part)
    const file = this.incoming
    const saved = file?.accept(part)
    if (!part.last) return saved
    this.incoming = undefined
    const task = this.installing
      .then(async () => {
        await saved
        this.check(peer, part.primaryTerm)
        if (epoch !== this.epoch) return
        const current = this.history.current
        if (current?.commitId === part.commitId && current.sequence === part.sequence) return this.report(peer, true)
        if (!current || part.previousId !== current.commitId) return this.report(peer)
        if (part.sequence < current.sequence) throw new ReplicationError('The primary lowered its sequence')
        const data = file ? (await file.finish(false)).data : part.data
        await withReplicationLease(this.engine.writerConn, async conn => {
          this.check(peer, part.primaryTerm)
          await replicationPages(conn, {
            kind: 'install',
            data,
            previousId: part.previousId,
            cancelled: epoch,
            commitId: part.commitId,
            sequence: part.sequence,
            pageSize: part.pageSize,
            databasePages: part.databasePages,
          })
        })
        if (epoch !== this.epoch) return
        this.installed({ commitId: part.commitId, sequence: part.sequence })
        await this.report(peer, true)
      })
      .finally(() => file?.file.remove())
    this.installing = task.catch(error => reportEngineError(this.engine, error, 'install-pages', true))
    return task
  }

  async report(peer: string, commit = false) {
    const state = this.check(peer)
    const current = this.history.current
    if (!current) return
    await this.transport.sendAck(peer, {
      groupId: state.groupId,
      primaryTerm: state.primaryTerm,
      nodeId: this.engine.nodeId,
      batchId: commit ? current.commitId : '',
      commitId: current.commitId,
      ackedSeq: current.sequence,
      copyRequestId: this.engine.history.copyRequestId ?? undefined,
    })
  }

  ack(peer: string, ack: ReplicationAck) {
    const state = this.engine.coordinatorState
    if (
      !this.ready ||
      !ack.commitId ||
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
      void this.history
        .contains(ack.commitId, ack.ackedSeq)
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
    this.history.ack(peer, ack)
  }
}
