import { randomUUID } from 'node:crypto'
import type { PageLayout, PagePosition } from '../../core/driver/pages.js'
import type { GroupRoot, PinnedGroupRoot } from '../../core/storage/group.js'
import type { PagePart } from '../../transport/grpc/generated/replication.js'
import { PageEncoder } from '../../transport/grpc/page-transfer.js'
import { COMMIT_VERSION_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import { markCoordinatorSyncReady, requiresCoordinatorRejoinSync } from '../engine/coordinator-membership.js'
import { resetJoinerForCopy } from '../engine/copy-proof.js'
import { markRepairingBeforeCopy } from '../engine/local-membership.js'
import { reportEngineError } from '../engine/report-error.js'
import { ReplicationError } from '../errors.js'
import type { SyncAck, SyncComplete, SyncRequest } from '../types.js'
import { copyFromFile, copyFromStore, verifySnapshot } from './full-copy.js'
import type { PageGroup } from './group.js'
import { SnapshotWindow } from './snapshot-window.js'
import { IncomingPages, PageFile, readSnapshot, SnapshotBlocks } from './staging.js'

interface Copy {
  id: string
  peer: string
  resume?: PagePosition
  incoming?: IncomingPages
  upgrade: boolean
  storageName?: string
}

export class PageCopies {
  private request?: Copy
  private storeFails = false
  private readonly progress = new Map<string, SnapshotWindow>()
  private readonly blocks = new Map<string, { readers: number; blocks: SnapshotBlocks }>()
  private readonly serial = new Set<string>()

  constructor(private readonly group: PageGroup) {}

  close(peer: string, id?: string, interrupted = true) {
    const current = this.request
    if (interrupted && current?.peer === peer && (!id || id === current.id)) {
      this.request = undefined
      void current.incoming?.cancel()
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
    if (this.request || (upgrade && !upgrade.saved.includes(peer))) return
    const resume =
      !upgrade && !full && !this.group.replaced && !state.repairingNodeIds.includes(engine.nodeId)
        ? history.current
        : undefined
    const id = upgrade?.id ?? randomUUID()
    const storageName = resume || upgrade || this.storeFails ? undefined : this.group.storage.nameSharedWith(peer)
    const copy: Copy = { id, peer, resume, upgrade: !!upgrade, storageName }
    this.request = copy
    try {
      if (resume) await this.group.report(peer)
      else if (!upgrade) {
        if (state.featureLevel >= COMMIT_VERSION_FEATURE_LEVEL) await this.group.report(peer)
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
        storageName: copy.storageName,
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
      } else if (result.storageRoot) {
        await this.installFromStore(copy, result, result.storageRoot, state.primaryTerm)
      } else {
        if (result.resumed || !copy.incoming) throw new ReplicationError('The snapshot is absent')
        const image = await copy.incoming.finish(copy.upgrade)
        if (image.commitId !== result.commitId || image.sequence !== result.snapshotSeq || this.request !== copy)
          throw new ReplicationError('The snapshot ended at another commit')
        if (copy.upgrade) {
          await this.group.upgrade.saveUpgrade(image, peer)
          return
        }
        const recheck = await verifySnapshot(this.group, image, this.group.epoch)
        await this.group.replace(copyFromFile(this.group, image, recheck), copy.id, { peer, term: state.primaryTerm })
      }
      if (!copy.resume) {
        const rejoins = requiresCoordinatorRejoinSync(engine, engine.coordinatorState)
        engine.rejoin.copiedTerm = rejoins ? state.primaryTerm : null
      }
      if (this.request !== copy) return
      this.group.check(peer, state.primaryTerm)
      engine.history.anchoredTerm = state.primaryTerm
      engine.syncState.sourcePeerId = peer
      engine.syncState.phase = 'ready'
      engine.database.noteReadsServed()
      await markCoordinatorSyncReady(engine)
      if (this.request !== copy) return
      this.group.check(peer, state.primaryTerm)
      this.group.joined = true
      this.storeFails = false
      this.group.storage.reconcile()
      await this.group.report(peer)
    } catch (error) {
      if (this.request === copy) {
        this.group.joined = false
        if (result.storageRoot) this.storeFails = true
      }
      if (copy.upgrade) await this.group.upgrade.abortUpgrade(copy.id)
      throw error
    } finally {
      if (this.request === copy) this.request = undefined
      if (copy.upgrade) await copy.incoming?.cancel()
      else await copy.incoming?.file.remove()
    }
  }

  private async installFromStore(copy: Copy, { commitId, snapshotSeq }: SyncComplete, root: GroupRoot, term: bigint) {
    if (!copy.storageName || copy.incoming || commitId !== root.commitId)
      throw new ReplicationError('Unexpected copy in the object store')
    const stored = await this.group.engine.database.groupStorage.openCopy(root)
    try {
      const full = await copyFromStore(this.group, stored, { commitId, sequence: snapshotSeq })
      if (this.request !== copy) throw new ReplicationError('The primary changed during the copy')
      await this.group.replace(full, copy.id, { peer: copy.peer, term })
    } finally {
      await stored.discard()
    }
  }

  private async pinInStore(peer: string, storageName: string | undefined): Promise<PinnedGroupRoot | null> {
    const { engine, history, retention, storage } = this.group
    if (storageName === undefined) return null
    try {
      const pinned = await storage.pinFor(peer, storageName, point => {
        history.copies.readers.set(peer, point)
        retention.noteInstall(peer, point.commitId)
      })
      if (pinned === null || pinned.root.commitId === history.copies.readers.get(peer)?.commitId) return pinned
      pinned.release()
    } catch (error) {
      reportEngineError(engine, error, 'pin-storage-root', true)
    }
    history.copies.release(peer)
    return null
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
      (!upgrade &&
        (!history.current ||
          engine.inSync.restartProof ||
          engine.host?.owesRestartProof(engine) ||
          engine.history.termStartTerm !== primaryTerm))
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
    let pinned: PinnedGroupRoot | null = null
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
          pinned = await this.pinInStore(peer, request.storageName)
          check()
          position = pinned === null ? undefined : history.copies.readers.get(peer)
        }
        if (!upgrade && pinned === null) {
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
        storageRoot: pinned?.root,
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
      pinned?.release()
      window.close()
      this.progress.delete(peer)
    }
  }
}
