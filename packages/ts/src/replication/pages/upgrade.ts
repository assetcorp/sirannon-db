import { randomUUID } from 'node:crypto'
import { open, rm } from 'node:fs/promises'
import { ensureCdcEpoch } from '../../core/cdc/epoch.js'
import { replicationPages } from '../../core/driver/pages.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { STAGED_CHANGES_TABLE } from '../../core/internal-tables.js'
import { NODE_ID_META_KEY } from '../../core/sync/stamper.js'
import { deletePeerStates, deleteRolledBackChanges, selectTableExists } from '../../core/system-catalog/index.js'
import { deleteMetaValue, upsertMetaValue } from '../../core/system-catalog/meta-table.js'
import { ensurePageCommits, insertPageCommit } from '../../core/system-catalog/page-commits-table.js'
import { deleteLocalHistory } from '../../core/system-catalog/replication-history-meta.js'
import { deleteAllStagedChanges } from '../../core/system-catalog/staged-changes-table.js'
import { deleteSyncState } from '../../core/system-catalog/sync-state-table.js'
import { PAGE_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import { matchesPageUpgrade, pageVote } from '../coordinator/page-upgrade.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { ReplicationError } from '../errors.js'
import { withReplicationLease } from '../node/pooled-writer.js'
import type { PageGroup } from './group.js'
import { PageFile, type StagedImage } from './staging.js'

export const PAGE_BASE = 'page_snapshot'

async function clone(conn: SQLiteConnection, path: string) {
  const file = await open(path, 'wx', 0o600)
  try {
    await conn.transaction(async tx => {
      let first = 1
      for (;;) {
        const { pageSize, databasePages, data } = await replicationPages(tx, { kind: 'snapshot', first })
        const pages = new DataView(data.buffer, data.byteOffset, data.byteLength)
        const width = pageSize + 4
        const batch = Buffer.alloc((data.length / width) * pageSize)
        let offset = 0
        for (let i = 0; i < data.length; i += width) {
          const number = pages.getUint32(i)
          if (number !== first && first === 0x40000000 / pageSize + 1) {
            await file.writeFile(batch.subarray(0, offset))
            await file.writeFile(Buffer.alloc(pageSize))
            offset = 0
            first++
          }
          if (number !== first++) throw new ReplicationError('The upgrade snapshot has a missing page')
          batch.set(data.subarray(i + 4, i + width), offset)
          offset += pageSize
        }
        await file.writeFile(batch.subarray(0, offset))
        if (first > databasePages) return
      }
    })
  } finally {
    await file.close()
  }
}

async function prepareSnapshot(group: PageGroup, id: string) {
  const { database, writerConn } = group.engine
  const path = `${database.path}.upgrade-${randomUUID()}`
  try {
    await withReplicationLease(writerConn, conn => clone(conn, path))
    const copy = await database.openReplicationSnapshot(path)
    try {
      await copy.transaction(async tx => {
        await deletePeerStates(tx)
        await deleteSyncState(tx)
        await deleteLocalHistory(tx)
        await deleteMetaValue(tx, NODE_ID_META_KEY)
        await deleteRolledBackChanges(tx)
        if (await selectTableExists(tx, STAGED_CHANGES_TABLE)) await deleteAllStagedChanges(tx)
        await ensureCdcEpoch(tx)
        await upsertMetaValue(tx, PAGE_BASE, id)
        await ensurePageCommits(tx)
        await insertPageCommit(tx, id)
      })
      return await new PageFile(database.path, id).snapshot(copy, true)
    } finally {
      await copy.close()
    }
  } finally {
    for (const suffix of ['-shm', '-wal', '']) await rm(path + suffix, { force: true })
  }
}

export class PageUpgrade {
  private savedId?: string

  constructor(private readonly group: PageGroup) {}

  async prepare(state: ReplicationGroupState, pending: NonNullable<ReplicationGroupState['pageUpgrade']>) {
    const { engine } = this.group
    const id = engine.nodeId
    if (engine.coordinatorState?.pageUpgrade?.id !== pending.id) return
    if (
      pending.leases[id] !== engine.host?.liveLease ||
      !matchesPageUpgrade(state, pending, node => engine.host?.records?.sessions.get(node) ?? null)
    )
      return this.abortUpgrade(pending.id)
    if (!pending.inSync.includes(id) || pending.saved.includes(id) || this.savedId === pending.id) return
    try {
      if (id !== pending.primary) {
        if (pending.saved.includes(pending.primary) && this.group.transport.admitted(pending.primary))
          await this.group.copies.join(pending.primary)
        return
      }
      const image = await prepareSnapshot(this.group, pending.id)
      await this.saveUpgrade(image)
    } catch (error) {
      await this.abortUpgrade(pending.id)
      throw error
    }
  }

  async saveUpgrade(image: StagedImage, peer?: string) {
    const epoch = this.group.epoch
    await withReplicationLease(this.group.engine.writerConn, conn =>
      replicationPages(conn, {
        ...image,
        kind: 'verify',
        previousId: '',
        cancelled: epoch,
      }),
    )
    if (peer) this.group.check(peer)
    if (this.group.epoch !== epoch) throw new ReplicationError('The upgrade lost its opening')
    await this.vote(image.commitId, image.sequence)
  }

  abortUpgrade(id: string) {
    return this.vote(id, null)
  }

  private async vote(id: string, sequence: bigint | null) {
    const { engine } = this.group
    const config = engine.config.coordinator
    const lease = engine.host?.liveLease
    if (!config || !lease || engine.coordinatorState?.pageUpgrade?.id !== id) return
    const input = {
      clusterId: config.clusterId,
      groupId: config.groupId,
      featureLevel: PAGE_FEATURE_LEVEL,
      [pageVote]: { id, nodeId: engine.nodeId, lease, sequence },
    }
    const state = await config.coordinator.raiseFeatureLevel(input)
    if (
      state?.pageSnapshotId === id ||
      (state?.pageUpgrade?.id === id && state.pageUpgrade.saved.includes(engine.nodeId))
    )
      this.savedId = id
  }
}
