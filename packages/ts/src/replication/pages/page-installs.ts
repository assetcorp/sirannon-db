import { type PageDelta, replicationPages } from '../../core/driver/pages.js'
import { BATCH_TARGET_BYTES } from '../../core/sync/change-bytes.js'
import type { PagePart } from '../../transport/grpc/generated/replication.js'
import { reportEngineError } from '../engine/report-error.js'
import { ReplicationError } from '../errors.js'
import { withReplicationLease } from '../node/pooled-writer.js'
import type { PageGroup } from './group.js'
import type { IncomingPages } from './staging.js'

interface Pending {
  peer: string
  epoch: Int32Array
  first: PagePart
  following: PageDelta[]
  bytes: number
  saved: Promise<void>
}

export class PageInstalls {
  private installing = Promise.resolve()
  private pending?: Pending

  constructor(private readonly group: PageGroup) {}

  enqueue(
    peer: string,
    part: PagePart,
    epoch: Int32Array,
    compact: boolean,
    file?: IncomingPages,
    stored?: Promise<void>,
  ) {
    const pending = this.pending
    const single = !compact && !file
    if (
      pending &&
      single &&
      pending.peer === peer &&
      pending.epoch === epoch &&
      pending.first.primaryTerm === part.primaryTerm
    ) {
      const previous = pending.following.at(-1) ?? pending.first
      if (
        previous.commitId === part.previousId &&
        previous.sequence <= part.sequence &&
        pending.bytes + part.data.byteLength <= BATCH_TARGET_BYTES
      ) {
        const { previousId, commitId, sequence, pageSize, databasePages, data } = part
        pending.following.push({ previousId, commitId, sequence, pageSize, databasePages, data })
        pending.bytes += data.byteLength
        return pending.saved
      }
    }
    const following: PageDelta[] = []
    const saved = Promise.allSettled([this.installing, stored]).then(async ([, result]) => {
      if (this.pending?.following === following) this.pending = undefined
      if (result.status === 'rejected') throw result.reason
      await this.install(peer, epoch, part, following, compact, file)
    })
    if (file) {
      const remove = () =>
        file.file.remove().catch(error => reportEngineError(this.group.engine, error, 'remove-staged-pages', true))
      void saved.then(remove, remove)
    }
    this.pending = single ? { peer, epoch, first: part, following, bytes: part.data.byteLength, saved } : undefined
    this.installing = saved.catch(error => {
      if (epoch === this.group.epoch) reportEngineError(this.group.engine, error, 'install-pages', true)
    })
    return saved
  }

  private async install(
    peer: string,
    epoch: Int32Array,
    part: PagePart,
    following: PageDelta[],
    compact: boolean,
    file?: IncomingPages,
  ) {
    const group = this.group
    if (epoch !== group.epoch) return
    group.check(peer, part.primaryTerm)
    const current = group.history.current
    let first: PageDelta = part
    if (current?.commitId === part.commitId) {
      if (current.sequence !== part.sequence) throw new ReplicationError('The retry changed its sequence')
      const next = following.shift()
      if (!next) return group.report(peer, true)
      first = next
    }
    if (!current || first.previousId !== current.commitId) return group.report(peer)
    if (first.sequence < current.sequence) throw new ReplicationError('The primary lowered its sequence')
    const data = file ? (await file.finish(false)).data : first.data
    const last = following.at(-1) ?? first
    if (compact) await group.compaction.install(peer, part, data, epoch)
    else
      await withReplicationLease(group.engine.writerConn, async conn => {
        if (epoch !== group.epoch) return
        group.check(peer, part.primaryTerm)
        const installed = await replicationPages(conn, {
          kind: 'install',
          data,
          previousId: first.previousId,
          cancelled: epoch,
          commitId: first.commitId,
          sequence: first.sequence,
          pageSize: first.pageSize,
          databasePages: first.databasePages,
          following: following.length ? following : undefined,
        })
        if (following.length && installed.installedCommitId !== last.commitId)
          throw new ReplicationError('The replica did not save the last commit in the group')
      })
    if (epoch !== group.epoch) return
    group.history.advance(last.commitId, last.sequence)
    group.engine.lastSentSeq = group.engine.lastLocalSeq = last.sequence
    group.engine.appliedSeqByPeer.set(peer, last.sequence)
    await group.report(peer, true)
    group.storage.reconcile()
  }
}
