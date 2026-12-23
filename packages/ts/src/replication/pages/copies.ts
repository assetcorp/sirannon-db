import { randomUUID } from 'node:crypto'
import type { PageLayout, PagePosition } from '../../core/driver/pages.js'
import type { PagePart } from '../../transport/grpc/generated/replication.js'
import { PageEncoder } from '../../transport/grpc/page-transfer.js'
import { assertInboundCoordinatorMessage } from '../engine/coordinator-authority.js'
import { markCoordinatorSyncReady } from '../engine/coordinator-membership.js'
import { resetJoinerForCopy } from '../engine/copy-proof.js'
import { markRepairingBeforeCopy } from '../engine/local-membership.js'
import { reportEngineError } from '../engine/report-error.js'
import { ReplicationError } from '../errors.js'
import type { SyncAck, SyncComplete, SyncRequest } from '../types.js'
import type { PageGroup } from './group.js'
import { SnapshotWindow } from './snapshot-window.js'
import { IncomingPages, PageFile, readSnapshot, SnapshotBlocks } from './staging.js'

const REJOIN_RETRY_MS = 100

interface Copy {
  id: string
  peer: string
  resume?: PagePosition
  incoming?: IncomingPages
  upgrade: boolean
}

export class PageCopies {
  private request?: Copy
  private retry?: ReturnType<typeof setTimeout>
  private retryDelay = REJOIN_RETRY_MS
  private lastProgress = 0
  private readonly progress = new Map<string, SnapshotWindow>()
  private readonly blocks = new Map<string, { readers: number; blocks: SnapshotBlocks }>()
  private readonly serial = new Set<string>()

  constructor(private readonly group: PageGroup) {}

  newerTerm(
    peer: string,
    frame: { groupId: string; primaryTerm: bigint },
    direction: 'sync-request' | 'ack' | 'sync-data',
  ) {
    const { engine } = this.group
    if (!engine.running || engine.groupStateRefresh.pending) return
    void assertInboundCoordinatorMessage(engine, frame, peer, direction).catch(error =>
      reportEngineError(engine, error, 'refresh-page-term', true),
    )
  }

  resetProgress() {
    clearTimeout(this.retry)
    this.retry = undefined
    this.retryDelay = REJOIN_RETRY_MS
    this.lastProgress = performance.now()
    this.group.engine.syncState.error = null
  }

  checkProgress() {
    const { engine, transport } = this.group
    const state = engine.coordinatorState
    if (!state || !this.group.active() || engine.syncState.phase !== 'pending' || engine.syncState.error) return
    if (performance.now() - this.lastProgress < engine.syncAckTimeoutMs) return
    const peer = state.currentPrimary?.nodeId
    const reason = !peer
      ? 'waiting for a primary'
      : peer === engine.nodeId
        ? 'waiting for primary authority'
        : !transport.admitted(peer)
          ? `no open connection to primary '${peer}'`
          : this.request
            ? `waiting for a page copy from '${peer}'`
            : `unable to start a page copy from '${peer}'`
    const message = `Group '${state.groupId}' made no progress in term ${state.primaryTerm} for ${engine.syncAckTimeoutMs}ms, ${reason}`
    engine.syncState.error = message
    const error = new ReplicationError(message)
    reportEngineError(engine, error, 'page-replication', true)
    try {
      engine.host?.report(error)
    } catch {}
  }

  close(peer: string, id?: string, interrupted = true) {
    if (!id && this.group.engine.coordinatorState?.currentPrimary?.nodeId === peer) {
      clearTimeout(this.retry)
      this.retry = undefined
    }
    const current = this.request
    if (interrupted && current?.peer === peer && (!id || id === current.id)) {
      this.request = undefined
      void current.incoming?.cancel()
      if (id && !current.upgrade && this.group.transport.admitted(peer)) {
        this.retry = setTimeout(
          () => {
            this.retry = undefined
            this.group.tick()
          },
          this.retryDelay * (1 + Math.random()),
        )
        this.retryDelay = Math.min(1000, this.retryDelay * 2)
        this.retry.unref()
      }
      if (current.upgrade)
        void this.group.upgrade
          .abortUpgrade(current.id)
          .catch(error => reportEngineError(this.group.engine, error, 'abort-page-upgrade', true))
    }
    const progress = this.progress.get(peer)
    if (progress && (!id || id === progress.id)) progress.close()
  }

  async join(peer: string, full = false) {
    const { engine, history, transport } = this.group
    const state = this.group.check(peer)
    const upgrade = state.pageUpgrade
    if (this.request || this.retry || (upgrade && !upgrade.saved.includes(peer))) return
    const resume =
      !upgrade && !full && !this.group.replaced && !state.repairingNodeIds.includes(engine.nodeId)
        ? history.current
        : undefined
    const id = upgrade?.id ?? randomUUID()
    const copy = { id, peer, resume, upgrade: !!upgrade }
    this.request = copy
    try {
      if (resume) await this.group.report(peer)
      else if (!upgrade) {
        await markRepairingBeforeCopy(engine)
        if (state.repairingNodeIds.includes(engine.nodeId))
          await PageFile.discardInterruptedCopies(engine.database.path, () => this.request === copy)
      }
      if (this.request !== copy) return
      this.group.check(peer, state.primaryTerm)
      await transport.requestSync(peer, {
        requestId: id,
        groupId: state.groupId,
        primaryTerm: state.primaryTerm,
        joinerNodeId: engine.nodeId,
        completedTables: [],
        commitId: resume?.commitId,
        sequence: resume?.sequence,
      })
    } catch (error) {
      this.close(peer, id)
      throw error
    }
  }

  async receive(peer: string, part: PagePart) {
    const { engine, transport } = this.group
    const state = this.group.check(peer, part.primaryTerm)
    const copy = this.request
    if (
      !copy ||
      part.groupId !== state.groupId ||
      copy.peer !== peer ||
      copy.id !== part.requestId ||
      copy.resume ||
      (copy.upgrade &&
        (part.commitId !== state.pageUpgrade?.id || part.sequence !== BigInt(state.pageUpgrade.sequence ?? -1)))
    )
      throw new ReplicationError('The snapshot does not match the request')
    copy.incoming ??= new IncomingPages(engine.database.path, part, copy.upgrade)
    await copy.incoming.accept(part)
    if (this.request !== copy) return
    this.group.check(peer, part.primaryTerm)
    this.resetProgress()
    await transport.sendSyncAck(peer, {
      groupId: state.groupId,
      primaryTerm: state.primaryTerm,
      requestId: part.requestId,
      joinerNodeId: engine.nodeId,
      success: true,
      table: '',
      batchIndex: 0,
      partIndex: part.partIndex,
    })
  }

  async complete(peer: string, result: SyncComplete) {
    const { engine, history } = this.group
    const copy = this.request
    if (!copy || copy.peer !== peer || copy.id !== result.requestId) return
    try {
      const state = this.group.check(peer, result.primaryTerm)
      if (
        result.groupId !== state.groupId ||
        result.manifests.length ||
        result.historyPoint ||
        result.primaryTerm !== state.primaryTerm
      )
        throw new ReplicationError('Unexpected snapshot completion')
      if (copy.resume) {
        if (!result.resumed && result.commitId === '' && result.snapshotSeq === 0n) {
          this.request = undefined
          return await this.join(peer, true)
        }
        if (
          !result.resumed ||
          result.commitId !== copy.resume.commitId ||
          result.snapshotSeq !== copy.resume.sequence ||
          history.current !== copy.resume
        )
          throw new ReplicationError('The primary resumed a different commit')
      } else {
        if (result.resumed || !copy.incoming) throw new ReplicationError('The snapshot is absent')
        const image = await copy.incoming.finish(copy.upgrade)
        if (image.commitId !== result.commitId || image.sequence !== result.snapshotSeq || this.request !== copy)
          throw new ReplicationError('The snapshot ended at another commit')
        if (copy.upgrade) {
          await this.group.upgrade.saveUpgrade(image, peer)
          return
        }
        await this.group.replace(image, copy.id, peer, state.primaryTerm)
        engine.rejoin.copiedTerm = state.primaryTerm
      }
      if (this.request !== copy) return
      this.group.check(peer, state.primaryTerm)
      engine.history.anchoredTerm = state.primaryTerm
      engine.syncState.sourcePeerId = peer
      this.resetProgress()
      engine.syncState.phase = 'ready'
      await markCoordinatorSyncReady(engine)
      if (this.request !== copy) return
      this.group.check(peer, state.primaryTerm)
      this.group.joined = true
      await this.group.report(peer)
    } catch (error) {
      if (this.request === copy) this.group.joined = false
      if (copy.upgrade) await this.group.upgrade.abortUpgrade(copy.id)
      throw error
    } finally {
      if (this.request === copy) this.request = undefined
      if (copy.upgrade) await copy.incoming?.cancel()
      else await copy.incoming?.file.remove()
    }
  }

  acknowledge(peer: string, ack: SyncAck) {
    const pending = this.progress.get(peer)
    const state = this.group.engine.coordinatorState
    if (
      !pending ||
      pending.id !== ack.requestId ||
      ack.primaryTerm !== state?.primaryTerm ||
      ack.groupId !== state?.groupId ||
      ack.joinerNodeId !== peer
    )
      return
    pending.acknowledge(ack)
  }

  async serve(peer: string, request: SyncRequest) {
    const { engine, transport, history } = this.group
    const { requestId, commitId, sequence, primaryTerm, groupId } = request
    const state = this.group.check(peer, primaryTerm, true)
    const opening = transport.remoteIds.get(peer)
    const upgrade = state.pageUpgrade
    if (
      !opening ||
      !requestId ||
      groupId !== state.groupId ||
      primaryTerm !== state.primaryTerm ||
      request.joinerNodeId !== peer ||
      this.progress.has(peer) ||
      request.completedTables.length ||
      request.historyTail ||
      (commitId === undefined) !== (sequence === undefined) ||
      (upgrade && (requestId !== upgrade.id || commitId !== undefined || !upgrade.inSync.includes(peer))) ||
      (!upgrade && (!history.current || engine.inSync.restartProof || engine.history.termStartTerm !== primaryTerm))
    )
      throw new ReplicationError('Invalid request for a page copy')
    const epoch = this.group.epoch
    const limit = upgrade || this.serial.has(peer) ? 1 : Math.min(engine.maxPendingBatches, 8)
    const window = new SnapshotWindow(requestId, peer, this.group, limit, false, engine.copyRates.fullCopy)
    this.progress.set(peer, window)
    const check = () => {
      const current = this.group.check(peer, primaryTerm, true)
      if (
        epoch !== this.group.epoch ||
        transport.remoteIds.get(peer) !== opening ||
        current.pageUpgrade?.id !== upgrade?.id
      )
        throw new ReplicationError('The group changed during the copy')
      return current
    }
    try {
      let position: PagePosition | undefined
      if (commitId !== undefined && sequence !== undefined) {
        if (!/^[0-9a-f]{32}$/.test(commitId) || sequence < 0n) throw new ReplicationError('Invalid resume position')
        position = history.lookup(commitId, sequence)
      } else {
        let encoder: PageEncoder | undefined
        const send = async (snapshot: PageLayout & PagePosition, chunk: Uint8Array, last: boolean) => {
          const { pageSize, databasePages, commitId, sequence } = snapshot
          encoder ??= new PageEncoder(
            { pageSize, databasePages, commitId, sequence, requestId, previousId: '', primaryTerm, groupId },
            transport.sizeLimit,
          )
          for (const part of encoder.parts(chunk, last)) {
            check()
            await window.send(part)
          }
        }
        if (upgrade) {
          const file = new PageFile(engine.database.path, upgrade.id)
          const image = await file.recover()
          if (!image || image.commitId !== upgrade.id) throw new ReplicationError('The upgrade snapshot is absent')
          for await (const { chunk, last } of file.chunks(image)) await send(image, chunk, last)
          position = image
        } else {
          if (engine.coordinatorState?.inSyncNodeIds.includes(peer))
            throw new ReplicationError('The replica is in sync')
          history.peers.delete(peer)
          history.copies.release(peer)
          await resetJoinerForCopy(engine, peer, request)
          if (check().inSyncNodeIds.includes(peer)) throw new ReplicationError('The replica joined during the copy')
          if (!engine.snapshotConnectionFactory)
            throw new ReplicationError('A page copy requires a snapshot connection')
          const reader = await (this.group.openSnapshot?.() ??
            engine.database.openReplicationSnapshot(engine.database.path, true))
          let release: (() => void) | undefined
          const share = (position: PagePosition) => {
            check()
            const point = history.lookup(position.commitId, position.sequence)
            if (!point) throw new ReplicationError('The copy is out of date')
            this.group.retention.noteInstall(peer, position.commitId)
            history.copies.readers.set(peer, { ...position, order: point.order, time: point.time })
            const key = `${primaryTerm}/${position.commitId}/${position.sequence}`
            const shared = this.blocks.get(key) ?? { readers: 0, blocks: new SnapshotBlocks() }
            this.blocks.set(key, shared)
            shared.readers++
            release = () => {
              if (--shared.readers === 0) this.blocks.delete(key)
            }
            return shared.blocks
          }
          try {
            position = await reader.transaction(tx => readSnapshot(tx, send, share))
          } finally {
            release?.()
            await reader.close()
          }
        }
      }
      check()
      if (!upgrade && position) history.offer(peer, position, commitId === undefined)
      await transport.sendSyncComplete(peer, {
        groupId,
        primaryTerm,
        requestId,
        manifests: [],
        resumed: !!position && commitId !== undefined,
        snapshotSeq: position?.sequence ?? 0n,
        commitId: position?.commitId ?? '',
      })
    } catch (error) {
      if (!upgrade && commitId === undefined) {
        history.copies.release(peer)
        if (window.interruptedBurst) this.serial.add(peer)
      }
      reportEngineError(engine, error, 'serve-page-snapshot', true)
      if (upgrade) await this.group.upgrade.abortUpgrade(upgrade.id)
      throw error
    } finally {
      window.close()
      this.progress.delete(peer)
    }
  }
}
