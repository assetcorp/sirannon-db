import { renameSync } from 'node:fs'
import { lstat } from 'node:fs/promises'
import { replicationPages } from '../../core/driver/pages.js'
import { selectMetaValue } from '../../core/system-catalog/meta-table.js'
import { ReplicationError } from '../errors.js'
import { withReplicationLease } from '../node/pooled-writer.js'
import { PAGE_BASE } from './base.js'
import type { PageGroup } from './group.js'
import { keepRolledBackChanges } from './kept-changes.js'
import type { StagedImage } from './staging.js'
import { syncDirectory } from './staging.js'

/**
 * Checks the contents and identity of a private database before installation.
 * @param group - The group that receives the snapshot.
 * @param image - The saved file and the position that the sender advertised.
 * @param epoch - Cancels verification when the primary changes.
 * @returns A check that detects changes to the verified file.
 * @internal
 */
export async function verifySnapshot(group: PageGroup, image: StagedImage, epoch: Int32Array) {
  const { engine } = group
  const path = image.data.path
  const before = await lstat(path, { bigint: true })
  if (!before.isFile() || before.size !== BigInt(image.databasePages * image.pageSize))
    throw new ReplicationError('The snapshot has the wrong length')
  const copy = await engine.database.openReplicationSnapshot(path, true)
  try {
    await replicationPages(copy, {
      ...image,
      kind: 'inspect',
      previousId: '',
      cancelled: epoch,
      stallTimeoutMs: engine.maxSyncDurationMs,
    })
    if ((await selectMetaValue(copy, PAGE_BASE)) !== engine.coordinatorState?.pageSnapshotId)
      throw new ReplicationError('The snapshot belongs to a different group')
  } finally {
    await copy.close()
  }
  return unchanged(path, before)
}

/**
 * Records the identity of a private file after a verified page update.
 * @param path - The private database.
 * @returns A check to perform before opening or moving the file.
 * @internal
 */
export async function checkFile(path: string) {
  return unchanged(path, await lstat(path, { bigint: true }))
}

function unchanged(path: string, before: import('node:fs').BigIntStats) {
  return async () => {
    const after = await lstat(path, { bigint: true })
    if (before.ino !== after.ino || before.ctimeNs !== after.ctimeNs || before.dev !== after.dev)
      throw new ReplicationError('The snapshot changed during verification')
  }
}

/**
 * Preserves the previous history before the replica publishes a complete database.
 * @param group - The group that requested the copy.
 * @param image - The incoming database or the pages of a saved upgrade.
 * @param requestId - The request that acknowledgements must match after installation.
 * @param peer - The primary that sent a full copy.
 * @param compacted - Checks the verified replacement of the current live history.
 * @param term - The term in which the primary sent the copy.
 * @internal
 */
export async function installSnapshot(
  group: PageGroup,
  image: StagedImage,
  requestId: string,
  peer?: string,
  term?: bigint,
  compacted?: () => Promise<void>,
) {
  const { engine, epoch, installation } = group
  const path = engine.database.path
  const check = () => {
    if (group.epoch !== epoch || !engine.running) throw new ReplicationError('The group closed during installation')
    if (peer) group.check(peer, term)
  }
  const verified = compacted ?? (peer && (await verifySnapshot(group, image, epoch)))
  check()
  if (!compacted) {
    const copy = peer && term !== undefined ? { path: image.data.path, primaryNodeId: peer, term } : undefined
    await withReplicationLease(engine.writerConn, live => keepRolledBackChanges(engine, live, copy))
    check()
  }
  async function replace() {
    if (!verified) throw new ReplicationError('The replica has no verified snapshot')
    for (const suffix of ['-wal', '-shm', '-journal']) {
      const other = await lstat(`${path}${suffix}`).catch(error => {
        if (error.code !== 'ENOENT') throw error
      })
      if (other) throw new ReplicationError('Another connection holds the replica open')
    }
    await verified()
    check()
    renameSync(image.data.path, path)
    await syncDirectory(path)
    await installation.record(requestId, image.commitId)
  }
  await engine.database.installReplicationSnapshot(
    async conn => {
      check()
      if (peer) {
        const { pageSize } = await replicationPages(conn, { kind: 'enable' })
        const limit = await (await conn.prepare('PRAGMA main.max_page_count')).get<{
          max_page_count: bigint | number
        }>()
        if (pageSize !== image.pageSize || !limit || Number(limit.max_page_count) < image.databasePages)
          throw new ReplicationError('The snapshot exceeds the replica limit or uses a different page size')
      }
      check()
      await installation.invalidate()
      group.replaced = true
      engine.history.copyRequestId = null
      check()
      if (!peer) {
        await replicationPages(conn, {
          ...image,
          kind: 'install',
          previousId: '',
          cancelled: epoch,
          stallTimeoutMs: engine.maxSyncDurationMs,
        })
        await installation.record(requestId, image.commitId)
      }
    },
    verified ? replace : undefined,
  )
  check()
}
