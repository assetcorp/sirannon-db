import { encodeRoot, type PieceHold, type StoredRoot } from './format.js'
import { reservedWriter } from './local-state.js'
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

  override async reserve(writerId: string, piece: number): Promise<void> {
    if (this.published) await super.reserve(writerId, piece)
  }

  /**
   * Writes the state file, after which a node that opens the database takes the restored one, and lets the next upload
   * store its root.
   *
   * @param writerId - The identifier of this writer.
   * @param term - The term of this writer, which is higher than every earlier one.
   * @param holds - The holds that the root records.
   */
  async publish(writerId: string, term: bigint, holds: readonly PieceHold[]): Promise<void> {
    const root: StoredRoot = { ...this.root, pieces: this.table.records(), holds: [...holds] }
    const writers = [reservedWriter(writerId, this.nextPiece)]
    await this.save({ term, writers, root: encodeRoot(root, this.proof) })
    this.published = true
  }
}
