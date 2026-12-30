import { replicationPages } from '../../core/driver/pages.js'
import { checkpointTruncate } from '../../core/encryption/key-change-steps.js'
import { selectMetaValue } from '../../core/system-catalog/meta-table.js'
import { selectPageCommit } from '../../core/system-catalog/page-commits-table.js'
import type { PagePart, ReplicationMessage } from '../../transport/grpc/generated/replication.js'
import { ReplicationError } from '../errors.js'
import { PAGE_BASE } from './base.js'
import { COMPACT_WINDOW, PrimaryCompaction } from './compact-primary.js'
import { checkFile, copyFromFile, verifySnapshot } from './full-copy.js'
import type { PageGroup } from './group.js'
import { installFullCopy } from './install.js'
import { IncomingPages, type StagedImage } from './staging.js'

type Data = StagedImage['data'] | Uint8Array

class PrivateCopy {
  private incoming?: IncomingPages
  private image?: StagedImage
  private verified?: () => Promise<void>
  private readonly base: IncomingPages
  readonly id: string

  constructor(
    private readonly group: PageGroup,
    part: PagePart,
  ) {
    this.id = part.requestId
    if (!/^[0-9a-f]{32}$/.test(this.id)) throw new ReplicationError('Invalid compaction request')
    this.base = this.incoming = new IncomingPages(group.engine.database.path, part)
  }

  async remove() {
    await this.incoming?.cancel()
    await this.base.file.remove()
  }

  async receive(part: PagePart, epoch: Int32Array) {
    this.incoming ??= new IncomingPages(this.group.engine.database.path, part)
    const incoming = this.incoming
    if (!!part.requestId !== (incoming === this.base)) throw new ReplicationError('Unexpected compaction snapshot')
    await incoming.accept(part)
    if (!part.last) return
    const saved = await incoming.finish(false)
    this.incoming = undefined
    if (incoming === this.base) {
      this.image = saved
      this.verified = await verifySnapshot(this.group, saved, epoch)
      await this.verified()
    } else {
      try {
        await this.apply(part, saved.data, epoch, false)
      } finally {
        await incoming.file.remove()
      }
    }
  }

  private async apply(part: PagePart, data: Data, epoch: Int32Array, final: boolean) {
    const { engine } = this.group
    const previous = this.image
    if (
      !previous ||
      !this.verified ||
      this.incoming ||
      previous.sequence > part.sequence ||
      (final ? this.id !== part.commitId : previous.commitId !== part.previousId)
    )
      throw new ReplicationError('The compacted file lacks the preceding commit')
    await this.verified()
    const { pageSize, databasePages, commitId, sequence } = part
    const path = previous.data.path
    const conn = await engine.database.openReplicationSnapshot(path)
    try {
      await replicationPages(conn, {
        kind: 'install',
        data,
        pageSize,
        databasePages,
        commitId,
        sequence,
        cancelled: epoch,
        previousId: previous.commitId,
      })
      if (
        (await selectMetaValue(conn, PAGE_BASE)) !== engine.coordinatorState?.pageSnapshotId ||
        (final && (await selectPageCommit(conn, part.previousId))?.sequence !== sequence)
      )
        throw new ReplicationError('The compacted file has a different history')
      await checkpointTruncate(conn)
    } finally {
      await conn.close()
    }
    this.verified = await checkFile(path)
    this.image = { pageSize, databasePages, commitId, sequence, data: previous.data }
  }

  async install(peer: string, part: PagePart, data: Data, epoch: Int32Array) {
    const { group } = this
    const request = group.engine.history.copyRequestId
    if (!request || group.history.current?.sequence !== part.sequence)
      throw new ReplicationError('The replica cannot prove its live position')
    await this.apply(part, data, epoch, true)
    if (!this.verified || !this.image || epoch !== group.epoch) throw new ReplicationError('The private copy expired')
    const copy = copyFromFile(group, this.image, this.verified)
    await installFullCopy(group, copy, request, { peer, term: part.primaryTerm }, true)
    group.replaced = false
    group.engine.history.copyRequestId = request
  }
}

export class LiveCompaction {
  private primary?: PrimaryCompaction
  private copy?: PrivateCopy
  private pending = 0
  private tail = Promise.resolve()

  constructor(private readonly group: PageGroup) {}

  begin() {
    this.primary = new PrimaryCompaction(this.group, () => {
      this.primary = undefined
    })
    return this.primary
  }

  private async discard() {
    const copy = this.copy
    this.copy = undefined
    await copy?.remove()
  }

  close(peer?: string) {
    this.primary?.disconnect(peer)
    if (peer && peer !== this.group.engine.coordinatorState?.currentPrimary?.nodeId) return
    this.tail = this.tail.then(() => this.discard()).catch(() => undefined)
  }

  receive(peer: string, message: ReplicationMessage) {
    const { compactPart, compactAck, compactCancel } = message
    const { epoch, transport } = this.group
    if (compactAck) {
      this.group.check(peer, compactAck.primaryTerm, true)
      return this.primary?.acknowledge(peer, compactAck)
    }
    if (!this.group.joined || this.pending >= COMPACT_WINDOW)
      throw new ReplicationError('Unexpected compaction transfer')
    this.group.check(peer, compactPart?.primaryTerm ?? compactCancel?.primaryTerm)
    this.pending++
    this.tail = this.tail
      .then(async () => {
        if (epoch !== this.group.epoch) return
        if (compactCancel && compactCancel.requestId === this.copy?.id) await this.discard()
        if (compactPart) await this.save(peer, compactPart, epoch)
      })
      .catch(() => {
        if (epoch === this.group.epoch)
          void transport.refusePeer(peer, new ReplicationError('Invalid compaction transfer'))
      })
      .finally(() => {
        this.pending--
      })
  }

  private async save(peer: string, part: PagePart, epoch: Int32Array) {
    const { groupId, primaryTerm, partIndex } = part
    const { engine, transport } = this.group
    let success = false
    try {
      this.copy ??= new PrivateCopy(this.group, part)
      await this.copy.receive(part, epoch)
      success = true
    } catch {
      await this.discard()
    }
    if (epoch !== this.group.epoch) return
    this.group.check(peer, primaryTerm)
    await transport.sendCompact(peer, {
      compactAck: {
        groupId,
        primaryTerm,
        partIndex,
        requestId: part.requestId || part.commitId,
        joinerNodeId: engine.nodeId,
        success,
        error: '',
        table: '',
        batchIndex: 0,
      },
    })
  }

  install(peer: string, part: PagePart, data: Data, epoch: Int32Array) {
    const task = this.tail.then(async () => {
      if (epoch !== this.group.epoch || !this.copy) throw new ReplicationError('The replica needs a fresh snapshot')
      try {
        await this.copy.install(peer, part, data, epoch)
      } finally {
        await this.discard()
      }
    })
    this.tail = task.catch(() => undefined)
    return task
  }
}
