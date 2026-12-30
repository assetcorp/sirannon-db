import { rm } from 'node:fs/promises'
import { encodeRoot, type PieceHold, type StoredRoot } from './format.js'
import { localStatePath, syncDirectory, writeLocalState } from './local-state.js'
import type { PieceTable } from './piece-table.js'
import type { FoundRoot } from './root-discovery.js'
import { RootState } from './root-state.js'

/**
 * The newest index of a database that a restore builds. Until {@link RestoredState.publish}, no piece holds a root of
 * the restored database and the disk has no state file for it, so every node opens the earlier database under the same
 * name as it is.
 *
 * @internal
 */
export class RestoredState extends RootState {
  private published = false

  override get writesRoots(): boolean {
    return this.published
  }

  override async advance(found: FoundRoot, table: PieceTable, writerId: string): Promise<void> {
    if (this.published) await super.advance(found, table, writerId)
    else this.take(found, table)
  }

  /**
   * Writes the state file, after which a node that opens the database takes the restored one, and lets the next upload
   * store its root.
   *
   * @param path - The path that the restore writes to.
   * @param term - The term of this writer, which is higher than every earlier one.
   * @param holds - The holds that the root records.
   */
  async publish(path: string, term: bigint, holds: readonly PieceHold[]): Promise<void> {
    const root: StoredRoot = { ...this.root, pieces: this.table.records(), holds: [...holds] }
    const local = { ...this.local, term, root: encodeRoot(root, this.proof) }
    await writeLocalState(path, local)
    this.local = local
    this.published = true
  }

  /**
   * Deletes the state file, so that a node opens the earlier database again.
   *
   * @param path - The path that the restore writes to.
   */
  async withdraw(path: string): Promise<void> {
    await rm(localStatePath(path), { force: true })
    await syncDirectory(path)
  }
}
