import { randomUUID } from 'node:crypto'
import type { PageLayout, PagePosition } from '../../core/driver/pages.js'
import type { PagePart } from '../../transport/grpc/generated/replication.js'
import { PageEncoder } from '../../transport/grpc/page-transfer.js'
import { markCoordinatorSyncReady } from '../engine/coordinator-membership.js'
import { resetJoinerForCopy } from '../engine/copy-proof.js'
import { markRepairingBeforeCopy } from '../engine/local-membership.js'
import { reportEngineError } from '../engine/report-error.js'
import { ReplicationError } from '../errors.js'
import type { SyncAck, SyncComplete, SyncRequest } from '../types.js'
import type { PageGroup } from './group.js'
import { IncomingPages, PageFile, readSnapshot } from './staging.js'

interface Copy {
  id: string
  peer: string
  resume?: PagePosition
  incoming?: IncomingPages
  upgrade: boolean
}

interface Progress {
  id: string
  index: bigint
  finish(error?: Error): void
}

export class PageCopies {
  private request?: Copy
  private readonly progress = new Map<string, Progress>()
  private readonly serving = new Set<string>()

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
    if (progress && (!id || id === progress.id)) progress.finish(new ReplicationError('The snapshot stream closed'))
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
    pending.finish(
      ack.success && ack.partIndex === pending.index && ack.table === '' && ack.batchIndex === 0
        ? undefined
        : new ReplicationError('The replica refused a snapshot part'),
    )
  }

  private send(peer: string, part: PagePart) {
    const { engine, transport } = this.group
    return new Promise<void>((resolve, reject) => {
      const finish = (error?: Error) => {
        if (this.progress.get(peer)?.finish !== finish) return
        this.progress.delete(peer)
        clearTimeout(timer)
        if (error) reject(error)
        else resolve()
      }
      const timer = setTimeout(() => finish(new ReplicationError('The snapshot timed out')), engine.syncAckTimeoutMs)
      this.progress.set(peer, { id: part.requestId, index: part.partIndex, finish })
      void transport.sendPage(peer, part).catch(finish)
    })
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
      this.serving.has(peer) ||
      request.completedTables.length ||
      request.historyTail ||
      (commitId === undefined) !== (sequence === undefined) ||
      (upgrade && (requestId !== upgrade.id || commitId !== undefined || !upgrade.inSync.includes(peer))) ||
      (!upgrade && (!history.current || engine.inSync.restartProof || engine.history.termStartTerm !== primaryTerm))
    )
      throw new ReplicationError('Invalid request for a page copy')
    this.serving.add(peer)
    const check = () => {
      const current = this.group.check(peer, primaryTerm, true)
      if (transport.remoteIds.get(peer) !== opening || engine.coordinatorState?.pageUpgrade?.id !== upgrade?.id)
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
            await this.send(peer, part)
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
          await resetJoinerForCopy(engine, peer, request)
          if (check().inSyncNodeIds.includes(peer)) throw new ReplicationError('The replica joined during the copy')
          const reader = await engine.snapshotConnectionFactory?.()
          if (!reader) throw new ReplicationError('A page copy requires a snapshot connection')
          try {
            position = await reader.transaction(tx => readSnapshot(tx, send))
          } finally {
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
      reportEngineError(engine, error, 'serve-page-snapshot', true)
      if (upgrade) await this.group.upgrade.abortUpgrade(upgrade.id)
      throw error
    } finally {
      this.serving.delete(peer)
    }
  }
}
