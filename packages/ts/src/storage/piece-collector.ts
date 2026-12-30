import { findRootAt } from './root-discovery.js'
import type { RootState } from './root-state.js'
import type { StoreClient } from './store-client.js'

const PARALLEL_DELETIONS = 8

/**
 * The older roots whose pieces have to stay in the store.
 *
 * @internal
 */
export interface RootsInUse {
  /** The pieces of the older roots that operations of this node read from. */
  pinned: readonly number[]
  /**
   * The oldest piece whose root a replica of the group uses, or `null` while a replica has yet to report one. Outside a
   * group the field is absent.
   */
  oldestOfGroup?: number | null
}

/**
 * Deletes the pieces that no root in use refers to.
 *
 * @internal
 */
export class PieceCollector {
  private readonly heldPieces = new Map<number, readonly number[]>()
  private readonly unusedSince = new Map<number, number>()

  /**
   * @param client - The client of the database.
   * @param rootsInUse - Returns the older roots that this node and the other nodes read from.
   */
  constructor(
    private readonly client: StoreClient,
    private readonly rootsInUse: () => RootsInUse,
  ) {}

  /**
   * Deletes every piece that the newest root, a hold, and the other nodes leave unused. A piece that the store fails to
   * delete stays in the table, and the next call tries it again.
   *
   * @param state - The newest root of the database.
   */
  async collect(state: RootState): Promise<void> {
    const { pinned, oldestOfGroup } = this.rootsInUse()
    const unused = this.unusedByGroup(state, oldestOfGroup)
    if (unused.length === 0) return
    let kept: Set<number>
    try {
      kept = await this.keptPieces(state, pinned)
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

  private unusedByGroup(state: RootState, oldestOfGroup: number | null | undefined): number[] {
    const unused = state.unusedPieces
    const current = new Set(unused)
    for (const piece of this.unusedSince.keys()) if (!current.has(piece)) this.unusedSince.delete(piece)
    for (const piece of unused) if (!this.unusedSince.has(piece)) this.unusedSince.set(piece, state.rootPiece)
    if (oldestOfGroup === undefined) return unused
    if (oldestOfGroup === null) return []
    return unused.filter(piece => (this.unusedSince.get(piece) ?? state.rootPiece) <= oldestOfGroup)
  }

  private async keptPieces(state: RootState, pinned: readonly number[]): Promise<Set<number>> {
    const now = Date.now()
    const holds = state.root.holds.filter(({ expiresAt }) => expiresAt > now).map(({ rootPiece }) => rootPiece)
    const roots = new Set([...holds, ...pinned])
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
