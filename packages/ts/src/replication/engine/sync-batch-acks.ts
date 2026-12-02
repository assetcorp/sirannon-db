import { SyncError } from '../errors.js'
import type { SyncAck, SyncBatch } from '../types.js'
import type { ReplicationEngine } from './engine.js'

interface WaitingPage {
  peer: string
  table: string
  index: number
  resolve: (ack: SyncAck) => void
  timer: ReturnType<typeof setTimeout>
}

export class SyncBatchAcks {
  private readonly pages = new Map<string, WaitingPage>()
  constructor(private readonly engine: ReplicationEngine) {}
  received(ack: SyncAck): void {
    const page = this.pages.get(ack.requestId)
    if (!page || page.peer !== ack.joinerNodeId || page.table !== ack.table || page.index !== ack.batchIndex) return
    this.pages.delete(ack.requestId)
    clearTimeout(page.timer)
    page.resolve(ack)
  }
  abort(requestId: string): void {
    const page = this.pages.get(requestId)
    if (page)
      this.received({
        requestId,
        joinerNodeId: page.peer,
        table: page.table,
        batchIndex: page.index,
        success: false,
        error: 'Session aborted',
      })
  }
  send(peer: string, batch: SyncBatch): Promise<SyncAck> {
    return new Promise((resolve, reject) => {
      const fail = (reason: unknown) => {
        if (this.pages.get(batch.requestId) !== page) return
        this.pages.delete(batch.requestId)
        clearTimeout(page.timer)
        reject(reason)
      }
      const timer = setTimeout(
        () => fail(new SyncError(`Sync ack timeout for ${batch.table} batch ${batch.batchIndex}`, batch.requestId)),
        this.engine.syncAckTimeoutMs,
      )
      timer.unref?.()
      const page = { peer, table: batch.table, index: batch.batchIndex, resolve, timer }
      this.pages.set(batch.requestId, page)
      try {
        this.engine.config.transport.sendSyncBatch(peer, this.engine.decorate(batch)).catch(fail)
      } catch (error) {
        fail(error)
      }
    })
  }
}
