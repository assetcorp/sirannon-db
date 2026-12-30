import { lstat } from 'node:fs/promises'
import { replicationPages } from '../../core/driver/pages.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { StorageError } from '../../core/storage/errors.js'
import { reportEngineError } from '../engine/report-error.js'
import { ReplicationError } from '../errors.js'
import { withReplicationLease } from '../node/pooled-writer.js'
import type { FullCopy } from './full-copy.js'
import type { PageGroup } from './group.js'
import { keepRolledBackChanges } from './kept-changes.js'
import type { StagedImage } from './staging.js'

/**
 * The primary that sends a full copy, and the term in which it sends the copy.
 *
 * @internal
 */
export interface CopySender {
  peer: string
  term: bigint
}

function installationCheck(group: PageGroup, sender?: CopySender) {
  const { engine, epoch } = group
  return () => {
    if (group.epoch !== epoch || !engine.running) throw new ReplicationError('The group closed during installation')
    if (sender) group.check(sender.peer, sender.term)
  }
}

async function assertUnused(path: string): Promise<void> {
  for (const suffix of ['-wal', '-shm', '-journal']) {
    const other = await lstat(`${path}${suffix}`).catch(error => {
      if (error.code !== 'ENOENT') throw error
    })
    if (other) throw new ReplicationError('Another connection holds the replica open')
  }
}

async function assertFits(conn: SQLiteConnection, databaseBytes: number): Promise<void> {
  const { pageSize } = await replicationPages(conn, { kind: 'enable' })
  const limit = await (await conn.prepare('PRAGMA main.max_page_count')).get<{ max_page_count: bigint | number }>()
  if (!limit || Number(limit.max_page_count) * pageSize < databaseBytes)
    throw new ReplicationError('The snapshot exceeds the size limit of the replica')
}

async function markReplaced(group: PageGroup): Promise<void> {
  await group.installation.invalidate()
  group.replaced = true
  group.engine.history.copyRequestId = null
}

async function reportUnreadableChanges({ engine }: PageGroup, error: unknown): Promise<void> {
  if (!(await engine.database.groupStorage.isSupersededAt(error))) throw error
  const failure = new StorageError(
    'This replica cannot read every change that it holds, because the object store holds only a newer state of the database. The replica takes a full copy, and a change that the group lacks can be absent from the rolled-back changes',
    'STORAGE_PAGE_ABSENT',
    error,
  )
  reportEngineError(engine, failure, 'keep-rolled-back-changes', true)
}

/**
 * Installs the pages of a saved upgrade in the live database.
 * @param group - The group that installs the upgrade.
 * @param image - The pages of the upgrade.
 * @param requestId - The request that acknowledgements must match after installation.
 * @internal
 */
export async function installUpgrade(group: PageGroup, image: StagedImage, requestId: string): Promise<void> {
  const { engine, epoch, installation } = group
  const check = installationCheck(group)
  check()
  await withReplicationLease(engine.writerConn, live => keepRolledBackChanges(engine, live))
  check()
  await engine.database.installReplicationSnapshot(async conn => {
    check()
    await markReplaced(group)
    check()
    await replicationPages(conn, {
      ...image,
      kind: 'install',
      previousId: '',
      cancelled: epoch,
      stallTimeoutMs: engine.maxSyncDurationMs,
    })
    await installation.record(requestId, image.commitId)
  })
  check()
}

/**
 * Replaces the database of a replica with a verified copy.
 * @param group - The group that requests the copy.
 * @param copy - The copy.
 * @param requestId - The request that acknowledgements must match after installation.
 * @param sender - The primary that sends the copy.
 * @param sharesHistory - Whether the copy holds the whole history of the live database, as a compacted file does. The
 * replica otherwise keeps the changes that the copy lacks.
 * @internal
 */
export async function installFullCopy(
  group: PageGroup,
  copy: FullCopy,
  requestId: string,
  sender: CopySender,
  sharesHistory = false,
): Promise<void> {
  const { engine, installation } = group
  const { path } = engine.database
  const check = installationCheck(group, sender)
  check()
  if (!sharesHistory) {
    const incoming = { open: () => copy.open(), primaryNodeId: sender.peer, term: sender.term }
    await withReplicationLease(engine.writerConn, live => keepRolledBackChanges(engine, live, incoming)).catch(error =>
      reportUnreadableChanges(group, error),
    )
    check()
  }
  await group.storage.whileInstalling(() =>
    engine.database.installReplicationSnapshot(
      async conn => {
        check()
        await assertFits(conn, copy.databaseBytes)
        check()
        await markReplaced(group)
        check()
      },
      async () => {
        await assertUnused(path)
        await copy.recheck()
        check()
        await copy.install()
        await installation.record(requestId, copy.commitId)
      },
    ),
  )
  check()
}
