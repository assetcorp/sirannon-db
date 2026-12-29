import { findRootAt } from './root-discovery.js'
import type { RootState } from './root-state.js'
import type { StoreClient } from './store-client.js'

const PARALLEL_DELETIONS = 8

/**
 * Deletes the pieces that no root in use refers to.
 *
 * @internal
 */
export class PieceCollector {
  private readonly heldPieces = new Map<number, readonly number[]>()

  /**
   * @param client - The client of the database.
   * @param rootsInUse - Returns the pieces of the older roots that other nodes read from.
   */
  constructor(
    private readonly client: StoreClient,
    private readonly rootsInUse: () => readonly number[] = () => [],
  ) {}

  /**
   * Deletes every piece that the newest root, a hold, and the other nodes leave unused. A piece that the store fails to
   * delete stays in the table, and the next call tries it again.
   *
   * @param state - The newest root of the database.
   */
  async collect(state: RootState): Promise<void> {
    const unused = state.table.unused().filter(piece => piece !== state.rootPiece)
    if (unused.length === 0) return
    let kept: Set<number>
    try {
      kept = await this.keptPieces(state)
    } catch {
      return
    }
    const deletable = unused.filter(piece => !kept.has(piece))
    for (let at = 0; at < deletable.length; at += PARALLEL_DELETIONS) {
      await Promise.all(
        deletable.slice(at, at + PARALLEL_DELETIONS).map(piece =>
          this.client.remove(piece).then(
            () => state.table.forget(piece),
            () => undefined,
          ),
        ),
      )
    }
  }

  private async keptPieces(state: RootState): Promise<Set<number>> {
    const now = Date.now()
    const holds = state.root.holds.filter(({ expiresAt }) => expiresAt > now).map(({ rootPiece }) => rootPiece)
    const roots = new Set([...holds, ...this.rootsInUse()])
    roots.delete(state.rootPiece)
    for (const piece of this.heldPieces.keys()) if (!roots.has(piece)) this.heldPieces.delete(piece)
    const kept = new Set(roots)
    for (const rootPiece of roots) {
      let pieces = this.heldPieces.get(rootPiece)
      if (pieces === undefined) {
        const { root } = await findRootAt(this.client, state.proof, rootPiece)
        pieces = root.pieces.filter(({ liveBytes }) => liveBytes > 0).map(({ piece }) => piece)
        this.heldPieces.set(rootPiece, pieces)
      }
      for (const piece of pieces) kept.add(piece)
    }
    return kept
  }
}
