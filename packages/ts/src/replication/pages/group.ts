import { randomBytes } from 'node:crypto'
import { type PagePosition, replicationPages } from '../../core/driver/pages.js'
import { selectMaxAssignedChangeSeq } from '../../core/system-catalog/changes-table.js'
import { selectMetaValue } from '../../core/system-catalog/meta-table.js'
import { insertPageCommit, selectPageCommit } from '../../core/system-catalog/page-commits-table.js'
import type { PagePart } from '../../transport/grpc/generated/replication.js'
import type { GroupTransport } from '../../transport/grpc/group-transport.js'
import { PageDecoder } from '../../transport/grpc/page-transfer.js'
import { PAGE_FEATURE_LEVEL, ROW_EXPIRY_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import { awaitsTakeover } from '../coordinator/takeover-rules.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { reconcileInSyncSet } from '../engine/coordinator-membership.js'
import type { ReplicationEngine } from '../engine/engine.js'
import { removeLaggingReplicas } from '../engine/in-sync-lag.js'
import { updateInSyncSetFromCurrent } from '../engine/in-sync-updates.js'
import { applyRegistryMigrations } from '../engine/replicated-migrations.js'
import { reportEngineError } from '../engine/report-error.js'
import { checkRestartProof } from '../engine/restart-proof.js'
import { recoverHlcFromDurableState, restartUnfinishedFirstCopy } from '../engine/startup.js'
import { reportFromOutsideInSyncSet } from '../engine/takeover.js'
import { ReplicationError } from '../errors.js'
import { commitHooks, withReplicationLease } from '../node/pooled-writer.js'
import type { ReplicationAck } from '../types.js'
import { createBase, PAGE_BASE } from './base.js'
import { countBufferMemoryInGlobalHeapLimit } from './buffer-memory-accounting.js'
import { CommitRetention } from './commit-retention.js'
import { LiveCompaction } from './compaction.js'
import { PageCopies } from './copies.js'
import { PageHistory } from './history.js'
import { installSnapshot } from './install.js'
import { removePageLeftovers } from './leftovers.js'
import { groupPageSnapshot } from './lost-snapshot.js'
import { PageInstalls } from './page-installs.js'
import { pageGroups } from './registry.js'
import { IncomingPages, Installation, PageFile, type StagedImage } from './staging.js'
import { PageUpgrade } from './upgrade.js'

export class PageGroup {
  readonly history: PageHistory
  readonly retention = new CommitRetention(this)
  readonly compaction = new LiveCompaction(this)
  private compactCommit = false
  readonly copies = new PageCopies(this)
  private incoming?: IncomingPages
  readonly upgrade = new PageUpgrade(this)
  private observed?: string
  epoch = new Int32Array(new SharedArrayBuffer(4))
  private term?: bigint
  private store?: string
  private base?: string
  private pending?: string
  private busy = false
  private scheduled = false
  private readonly installs = new PageInstalls(this)
  readonly installation: Installation
  replaced = false
  private ready = false
  private swept = false
  joined = false

  constructor(
    readonly engine: ReplicationEngine,
    readonly transport: GroupTransport,
    readonly creationLevel: 5 | 6 = ROW_EXPIRY_FEATURE_LEVEL,
    readonly openSnapshot?: ReplicationEngine['snapshotConnectionFactory'],
  ) {
    if (creationLevel !== ROW_EXPIRY_FEATURE_LEVEL && creationLevel !== PAGE_FEATURE_LEVEL)
      throw new RangeError('A hosted group must start at feature level 5 or 6')
    countBufferMemoryInGlobalHeapLimit()
    this.installation = new Installation(engine.database.path, engine.nodeId, transport.group)
    this.history = new PageHistory(engine, transport)
    pageGroups.set(engine, this)
  }

  async createBase() {
    const position = await createBase(this.engine)
    await this.installation.record(position.commitId, position.commitId)
    return position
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
    if (!state?.pageUpgrade && !this.active() && !this.pending && this.term === undefined) {
      if (state && !this.swept && this.engine.history.active) this.tick()
      return false
    }
    this.transport.pages = this
    if (
      this.term !== state?.primaryTerm ||
      this.store !== state?.storeId ||
      this.base !== state?.pageSnapshotId ||
      this.observed !== state?.pageUpgrade?.id
    ) {
      this.store = state?.storeId
      if (state?.pageSnapshotId && this.observed) this.engine.inSync.copyProofs.clear()
      this.base = state?.pageSnapshotId
      this.observed = state?.pageUpgrade?.id
      this.pending = this.observed ?? this.pending
      this.cancel()
      this.engine.syncState.phase = 'pending'
      this.engine.history.termStartTerm = null
      this.term = state?.primaryTerm
      this.transport.localPrimaryTerm = this.term
    }
    if (this.engine.history.active) this.tick()
    return true
  }

  private cancel() {
    this.ready = false
    Atomics.store(this.epoch, 0, 1)
    this.epoch = new Int32Array(new SharedArrayBuffer(4))
    this.compaction.close()
    this.retention.clear()
    this.joined = false
    this.history.copies.clear()
    this.history.peers.clear()
    for (const id of this.transport.peers().keys()) this.copies.close(id)
    void this.incoming?.cancel()
    this.incoming = undefined
    commitHooks.delete(this.engine.writerConn)
  }

  stop() {
    this.cancel()
    this.transport.pages = undefined
    this.term = this.store = this.base = this.observed = undefined
  }

  async holdsCopy(state: ReplicationGroupState) {
    return !!state.pageSnapshotId && (await this.restartImage(state.pageSnapshotId)) !== null
  }

  async holdsDurabilityPoint(state: ReplicationGroupState) {
    const { pageSnapshotId, durabilityCommitId, durabilityPointSeq } = state
    if (!pageSnapshotId || !durabilityCommitId) return false
    const image = await this.restartImage(pageSnapshotId)
    if (image !== 'installed') return image?.commitId === durabilityCommitId && image.sequence === durabilityPointSeq
    return (await selectPageCommit(this.engine.writerConn, durabilityCommitId))?.sequence === durabilityPointSeq
  }

  private async restartImage(id: string): Promise<'installed' | StagedImage | null> {
    if ((await selectMetaValue(this.engine.writerConn, PAGE_BASE)) === id) return 'installed'
    const saved = await new PageFile(this.engine.database.path, id).recover()
    return saved?.commitId === id ? saved : null
  }

  disconnected(peer: string) {
    this.compaction.close(peer)
    this.history.copies.release(peer)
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
    if (!state) return
    if (!this.swept) {
      this.swept = true
      await removePageLeftovers(engine.database.path, [state.pageUpgrade?.id, state.pageSnapshotId]).catch(error =>
        reportEngineError(engine, error, 'remove-page-leftovers', true),
      )
    }
    if (!engine.host?.liveLease) return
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
        if (await restartUnfinishedFirstCopy(engine)) return
        engine.syncState.phase = 'ready'
        engine.senderLoop.start()
      }
      return
    }
    if (!this.ready) {
      const epoch = this.epoch
      await engine.senderLoop.stop()
      if (epoch !== this.epoch) return
      await this.activate(state)
      if (this.epoch !== epoch || state.primaryTerm !== engine.coordinatorState?.primaryTerm || !engine.running) return
      this.ready = true
      this.pending = undefined
    }
    if (engine.inSync.restartProof) return checkRestartProof(engine)
    if (awaitsTakeover(state)) return reportFromOutsideInSyncSet(engine)
    if (!peer) return
    if (peer === engine.nodeId) {
      if (state.repairingNodeIds.includes(peer) || state.faultedNodeIds.includes(peer)) return
      if (engine.history.termStartTerm !== state.primaryTerm) await this.promote(state)
      this.history.checkProgress()
      this.retention.schedule()
      await applyRegistryMigrations(engine)
      await reconcileInSyncSet(engine)
      await removeLaggingReplicas(engine)
    } else if (transport.admitted(peer) && !this.joined) {
      await this.copies.join(peer)
    }
  }

  private async promote(state: ReplicationGroupState) {
    const { engine, history } = this
    const epoch = this.epoch
    let current = history.current
    const snapshot = await groupPageSnapshot(engine, state)
    if (
      !current ||
      !(state.durabilityCommitId
        ? await history.contains(state.durabilityCommitId, state.durabilityPointSeq)
        : !state.pageSnapshotId && current.sequence >= state.durabilityPointSeq) ||
      !engine.coordinatorAuthority ||
      state.inSyncSessionLeases?.[engine.nodeId] !== engine.host?.liveLease
    )
      throw new ReplicationError('The primary lacks a verified page position')
    if (this.replaced) {
      const commitId = randomBytes(16).toString('hex')
      const sequence = await withReplicationLease(engine.writerConn, async conn => {
        await replicationPages(conn, { kind: 'enable' })
        return conn.transaction(tx => insertPageCommit(tx, commitId))
      })
      await this.installation.record(commitId, commitId)
      this.retention.noteInstall(engine.nodeId, commitId)
      this.installed({ commitId, sequence })
      current = this.history.current
      if (!current) throw new ReplicationError('The replacement lacks a commit')
      this.replaced = false
    }
    const start = current
    await recoverHlcFromDurableState(engine)
    if (engine.tracker) {
      const tables = await engine.log.getTablesInFkOrder(engine.writerConn)
      for (const table of tables) await engine.tracker.adoptTable(engine.writerConn, table)
    }
    await updateInSyncSetFromCurrent(engine, {
      purpose: 'the first page commit of the term',
      known: state,
      primaryTerm: state.primaryTerm,
      change: base =>
        base.pageSnapshotId === snapshot &&
        base.durabilityCommitId === start.commitId &&
        base.durabilityPointSeq === start.sequence
          ? null
          : {
              inSyncNodeIds: base.inSyncNodeIds,
              durabilityPointSeq: start.sequence,
              durabilityCommitId: start.commitId,
              pageSnapshotId: snapshot,
            },
    })
    if (
      epoch !== this.epoch ||
      !engine.running ||
      !engine.coordinatorAuthority ||
      state.primaryTerm !== engine.coordinatorState?.primaryTerm
    )
      return
    engine.history.termStartTerm = engine.history.anchoredTerm = state.primaryTerm
    engine.history.termStartSeq = engine.history.assignedBeforeTerm = current.sequence
    engine.inSync.acknowledgedSeq = current.sequence
    history.bind(state.primaryTerm)
    engine.syncState.phase = 'ready'
  }

  private async activate(state: ReplicationGroupState) {
    const { engine } = this
    const epoch = this.epoch
    const id = await groupPageSnapshot(engine, state)
    if (epoch !== this.epoch) return
    if (!state.pageSnapshotId) this.base = id
    const file = new PageFile(engine.database.path, id)
    await PageFile.discardInterruptedCopies(engine.database.path, () => epoch === this.epoch)
    if (epoch !== this.epoch) return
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
        engine.history.copyRequestId = await this.installation.recover(conn)
        this.replaced = !engine.history.copyRequestId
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
    await installSnapshot(this, image, requestId, peer, term)
    this.replaced = false
    this.installed(image)
    this.engine.history.copyRequestId = requestId
  }

  snapshot(peer: string, part: PagePart) {
    return this.copies.receive(peer, part)
  }

  closed(peer: string, id: string, interrupted: boolean) {
    this.copies.close(peer, id, interrupted)
  }

  async commit(peer: string, part: PagePart, compact: boolean) {
    const state = this.check(peer, part.primaryTerm)
    if (part.groupId !== state.groupId || part.requestId || !this.joined || !this.ready)
      throw new ReplicationError('The replica has no verified base')
    const epoch = this.epoch
    if (this.incoming && this.compactCommit !== compact) throw new ReplicationError('The commit changed type')
    this.compactCommit = compact
    const single = part.last && part.partIndex === 0n && !this.incoming
    if (single) new PageDecoder(part).accept(part)
    else this.incoming ??= new IncomingPages(this.engine.database.path, part)
    const file = this.incoming
    const saved = file?.accept(part)
    if (!part.last) return saved
    this.incoming = undefined
    return this.installs.enqueue(peer, part, epoch, compact, file, saved)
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
    if (this.ready) this.history.receiveAck(peer, ack)
  }
}
