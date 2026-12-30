import type { SQLiteConnection } from '../../core/driver/types.js'
import { CHANGES_TABLE, INTERNAL_TABLE_PREFIX } from '../../core/internal-tables.js'
import type { GroupStorage, StorageMember } from '../../core/storage/group.js'
import { selectMaxAssignedChangeSeq, selectMaxNodeChangeSeq } from '../../core/system-catalog/changes-table.js'
import { releaseCachedPages } from '../../core/system-catalog/connection-cache.js'
import { selectPageCommitVersion } from '../../core/system-catalog/page-commit-version-meta.js'
import { selectCountPageCommitIds, selectPageCommit } from '../../core/system-catalog/page-commits-table.js'
import { selectUserTableNames } from '../../core/system-catalog/sqlite-catalog.js'
import { StateOps } from '../log/state.js'

const SHORTEST_READ_INTERVAL_MS = 10_000

/**
 * Keeps the pages on disk that a node reads and writes when it takes over as the primary, so that a replica can take
 * over during an outage of the object store.
 *
 * @internal
 */
export class PromotionPages {
  private read?: { member: StorageMember; removals: number; at: number }

  /**
   * @param storage - The object storage mode of the database.
   * @param nodeId - The ID of this node.
   */
  constructor(
    private readonly storage: GroupStorage,
    private readonly nodeId: string,
  ) {}

  /** Reads the pages after the database opens and after other pages leave the disk, which fetches the absent ones. */
  async keep(): Promise<void> {
    const { read } = this
    const { member, removals } = this.storage
    if (member === null) return
    if (read?.member === member) {
      if (read.removals === removals || Date.now() < read.at + SHORTEST_READ_INTERVAL_MS) return
    }
    if (await this.storage.read(this.readPages)) this.read = { member, removals, at: Date.now() }
  }

  private readonly readPages = async (conn: SQLiteConnection): Promise<void> => {
    await releaseCachedPages(conn)
    await selectUserTableNames(conn, INTERNAL_TABLE_PREFIX)
    await new StateOps(conn).recoverInstalledHlc(CHANGES_TABLE)
    await selectMaxAssignedChangeSeq(conn)
    await selectMaxNodeChangeSeq(conn, CHANGES_TABLE, this.nodeId)
    await selectPageCommit(conn)
    await selectPageCommitVersion(conn)
    await selectCountPageCommitIds(conn)
  }
}
