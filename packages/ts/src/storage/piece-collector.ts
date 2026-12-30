import { ANY_KEY } from './format.js'
import { readRoot } from './root-discovery.js'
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
   * @param authorize - Confirms that this node can write to the store. The collector calls it before each deletion.
   */
  constructor(
    private readonly client: StoreClient,
    private readonly rootsInUse: () => RootsInUse,
    private readonly authorize: () => Promise<void>,
  ) {}

  /**
   * Deletes every piece that the newest root, a hold, and the other nodes leave unused. A piece that the store fails to
   * delete stays in the table, and the next call tries it again. The call deletes nothing while the disk holds an
   * earlier root, because this node needs the pieces of that root after a restart. It also deletes nothing until a
   * database is complete in the store, because the unused pieces can hold an earlier complete copy.
   *
   * @param state - The newest root of the database.
   */
  async collect(state: RootState): Promise<void> {
    if (!state.isSaved || state.phase === 'entering') return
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
        deletable.slice(at, at + PARALLEL_DELETIONS).map(piece => this.remove(state, piece).catch(() => undefined)),
      )
    }
  }

  private async remove(state: RootState, piece: number): Promise<void> {
    await this.authorize()
    await this.client.remove(piece)
    state.table.forget(piece)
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
    const unread = [...roots].filter(piece => !this.heldPieces.has(piece))
    if (unread.length > 0) await this.readHeldRoots(unread, pinned)
    const kept = new Set(roots)
    for (const pieces of this.heldPieces.values()) for (const piece of pieces) kept.add(piece)
    return kept
  }

  private async readHeldRoots(rootPieces: readonly number[], pinned: readonly number[]): Promise<void> {
    const listed = new Map((await this.client.list()).map(piece => [piece.index, piece]))
    for (const rootPiece of rootPieces) {
      const piece = listed.get(rootPiece)
      if (piece === undefined && !pinned.includes(rootPiece)) {
        this.heldPieces.set(rootPiece, [])
        continue
      }
      const { root } = await readRoot(this.client, ANY_KEY, piece ?? { index: rootPiece, byteLength: 0 })
      const used = root.pieces.filter(({ liveBytes }) => liveBytes > 0)
      this.heldPieces.set(
        rootPiece,
        used.map(record => record.piece),
      )
    }
  }
}
