import { type BigIntStats, renameSync } from 'node:fs'
import { lstat } from 'node:fs/promises'
import { type PagePosition, replicationPages } from '../../core/driver/pages.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import type { GroupCopy } from '../../core/storage/group.js'
import { selectMaxAssignedChangeSeq } from '../../core/system-catalog/changes-table.js'
import { selectMetaValue } from '../../core/system-catalog/meta-table.js'
import { selectPageCommit } from '../../core/system-catalog/page-commits-table.js'
import { ReplicationError } from '../errors.js'
import { PAGE_BASE } from './base.js'
import type { PageGroup } from './group.js'
import { type StagedImage, syncDirectory } from './staging.js'

/**
 * A verified copy of the whole database at one commit of the group, which takes the place of a replica's database.
 *
 * @internal
 */
export interface FullCopy extends PagePosition {
  readonly databaseBytes: number
  /** Opens a connection for reads, which the caller closes. */
  open(): Promise<SQLiteConnection>
  /** Checks that the copy is the same as at its verification. */
  recheck(): Promise<void>
  /** Puts the copy in the place of the database file. The caller closes every connection to both first. */
  install(): Promise<void>
}

async function assertSameGroup(group: PageGroup, copy: SQLiteConnection): Promise<void> {
  if ((await selectMetaValue(copy, PAGE_BASE)) !== group.engine.coordinatorState?.pageSnapshotId)
    throw new ReplicationError('The snapshot belongs to a different group')
}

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
    await assertSameGroup(group, copy)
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

function unchanged(path: string, before: BigIntStats) {
  return async () => {
    const after = await lstat(path, { bigint: true })
    if (before.ino !== after.ino || before.ctimeNs !== after.ctimeNs || before.dev !== after.dev)
      throw new ReplicationError('The snapshot changed during verification')
  }
}

/**
 * Describes a verified private database as a copy that a replica can install.
 * @param group - The group that receives the snapshot.
 * @param image - The saved file and its position.
 * @param recheck - The check that the verification of the file returns.
 * @returns The copy.
 * @internal
 */
export function copyFromFile(group: PageGroup, image: StagedImage, recheck: () => Promise<void>): FullCopy {
  const { database } = group.engine
  const { path: source } = image.data
  return {
    commitId: image.commitId,
    sequence: image.sequence,
    databaseBytes: image.databasePages * image.pageSize,
    open: () => database.openReplicationSnapshot(source, true),
    recheck,
    install: async () => {
      if (database.groupStorage.member !== null) return database.groupStorage.replaceFile(source)
      renameSync(source, database.path)
      await syncDirectory(database.path)
    },
  }
}

/**
 * Checks that a copy from the object store belongs to the group and ends at the commit that the primary reports.
 * @param group - The group that receives the copy.
 * @param copy - The copy, whose pages the object store holds.
 * @param position - The commit that the primary reports.
 * @returns The copy as one that a replica can install.
 * @internal
 */
export async function copyFromStore(group: PageGroup, copy: GroupCopy, position: PagePosition): Promise<FullCopy> {
  const conn = await copy.open()
  try {
    await assertSameGroup(group, conn)
    const latest = await selectPageCommit(conn)
    if (
      latest?.commitId !== position.commitId ||
      latest.sequence !== position.sequence ||
      (await selectMaxAssignedChangeSeq(conn)) !== position.sequence
    )
      throw new ReplicationError('The copy in the object store ends at another commit')
  } finally {
    await conn.close()
  }
  return {
    commitId: position.commitId,
    sequence: position.sequence,
    databaseBytes: copy.databaseBytes,
    open: () => copy.open(),
    recheck: async () => {},
    install: () => copy.install(),
  }
}
