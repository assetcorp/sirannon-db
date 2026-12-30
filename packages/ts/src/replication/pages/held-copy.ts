import { selectMetaValue } from '../../core/system-catalog/meta-table.js'
import { selectPageCommit } from '../../core/system-catalog/page-commits-table.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import type { ReplicationEngine } from '../engine/engine.js'
import { PAGE_BASE } from './base.js'
import { PageFile, type StagedImage } from './staging.js'

async function restartImage(engine: ReplicationEngine, id: string): Promise<'installed' | StagedImage | null> {
  if ((await selectMetaValue(engine.writerConn, PAGE_BASE)) === id) return 'installed'
  const saved = await new PageFile(engine.database.path, id).recover()
  return saved?.commitId === id ? saved : null
}

/**
 * Returns whether a restarted node has a complete copy of the group's pages.
 *
 * @param engine - The engine of the node.
 * @param state - The group.
 * @returns `true` for an installed copy, and for a saved upgrade that is yet to be installed.
 * @internal
 */
export async function holdsPageCopy(engine: ReplicationEngine, state: ReplicationGroupState): Promise<boolean> {
  return !!state.pageSnapshotId && (await restartImage(engine, state.pageSnapshotId)) !== null
}

/**
 * Returns whether the copy of a restarted node includes the last commit that the group confirms.
 *
 * @param engine - The engine of the node.
 * @param state - The group.
 * @returns `false` when the copy lacks the commit, or has it at another sequence.
 * @internal
 */
export async function holdsDurablePageCommit(
  engine: ReplicationEngine,
  state: ReplicationGroupState,
): Promise<boolean> {
  const { pageSnapshotId, durabilityCommitId, durabilityPointSeq } = state
  if (!pageSnapshotId || !durabilityCommitId) return false
  const image = await restartImage(engine, pageSnapshotId)
  if (image !== 'installed') return image?.commitId === durabilityCommitId && image.sequence === durabilityPointSeq
  return (await selectPageCommit(engine.writerConn, durabilityCommitId))?.sequence === durabilityPointSeq
}
