import { StorageError } from '../core/storage/errors.js'
import type { GroupRoot } from '../core/storage/group.js'
import type { DatabaseCommits } from './database-commits.js'
import type { NativePages } from './native-pages.js'
import type { PageFetcher } from './page-fetcher.js'
import { PieceTable } from './piece-table.js'
import { type FoundRoot, readRoot } from './root-discovery.js'
import type { RootState } from './root-state.js'
import type { StoreClient } from './store-client.js'

const LONGEST_COMMIT_WAIT_MS = 30_000
const PAGES_PER_ROUND = 4096

/**
 * The database that {@link RootAdoption} connects to the roots of another node.
 *
 * @internal
 */
export interface AdoptionParts {
  client: StoreClient
  native: NativePages
  state: RootState
  fetcher: PageFetcher
  commits: DatabaseCommits
  writerId: string
}

interface WaitingPages {
  /** The position of the commit that the pages belong to. */
  order: bigint
  pages: Uint32Array[]
}

/**
 * Makes the roots of a group's primary the newest ones of a replica, so that the replica can remove the pages in them
 * from disk.
 *
 * A replica has every page of a commit on disk before it adopts a root of that commit, so each absent page has the same
 * content in the earlier root and in the new one.
 *
 * @internal
 */
export class RootAdoption {
  private waiting: WaitingPages | null = null

  constructor(private readonly parts: AdoptionParts) {}

  /**
   * Reads a root from the store and makes it the newest one.
   *
   * @param root - The position of the root.
   * @returns `false` while the file of this replica lacks the commit of the root.
   * @throws A `StorageError` with `STORAGE_CONFLICT` when the root describes an incomplete copy of the database.
   */
  async adopt({ piece, byteLength }: Pick<GroupRoot, 'piece' | 'byteLength'>): Promise<boolean> {
    const { client, state, native } = this.parts
    const isNewest = piece === state.rootPiece && state.phase !== 'entering' && state.root.complete
    if (isNewest) {
      const { pending, logFrames, logFramesCopied } = native.status()
      if (pending === 0 && logFrames <= logFramesCopied) return true
      return state.exclusively(() => this.settleAtNewestRoot())
    }
    const found = await readRoot(client, state.proof, { index: piece, byteLength })
    if (!found.root.complete) {
      throw new StorageError(`Piece ${piece} of '${client.name}' describes an incomplete copy`, 'STORAGE_CONFLICT')
    }
    return state.exclusively(() => this.take(found, byteLength))
  }

  /**
   * Makes a root the newest one while the caller keeps every upload from starting.
   *
   * @param found - The root.
   * @param byteLength - The length of the piece that holds the root.
   * @returns `false` while the file of this replica lacks the commit of the root.
   */
  async take(found: FoundRoot, byteLength: number): Promise<boolean> {
    const { state, fetcher, commits, writerId } = this.parts
    const commit = await commits.fix(AbortSignal.timeout(LONGEST_COMMIT_WAIT_MS))
    try {
      if (commit.order < found.root.order) return false
      const table = new PieceTable(found.root.pieces)
      table.setLength(found.piece, byteLength)
      await state.advance(found, table, writerId)
      await this.settleUpTo(found.root.order, found.root.pages, commit.order)
    } finally {
      await commit.release()
    }
    await fetcher.settled()
    return true
  }

  private async settleAtNewestRoot(): Promise<boolean> {
    const { state, commits } = this.parts
    const commit = await commits.fix(AbortSignal.timeout(LONGEST_COMMIT_WAIT_MS))
    try {
      if (commit.order < state.root.order) return false
      await this.settleUpTo(state.root.order, state.root.pages, commit.order)
      return true
    } finally {
      await commit.release()
    }
  }

  private async settleUpTo(order: bigint, databasePages: number, fileOrder: bigint): Promise<void> {
    if (this.waiting !== null && this.waiting.order <= order) this.settle(this.waiting.pages, databasePages)
    else if (this.waiting !== null) return
    this.waiting = null
    const pages = await this.collectPending()
    if (fileOrder === order) this.settle(pages, databasePages)
    else if (pages.length > 0) this.waiting = { order: fileOrder, pages }
  }

  private async collectPending(): Promise<Uint32Array[]> {
    const { native } = this.parts
    const collected: Uint32Array[] = []
    try {
      for (;;) {
        const { pages } = await native.collect(PAGES_PER_ROUND, false, true)
        if (pages.length === 0) return collected
        collected.push(pages)
      }
    } catch (err) {
      for (const pages of collected) native.settle(pages, false)
      throw err
    }
  }

  private settle(collected: readonly Uint32Array[], databasePages: number): void {
    const { native } = this.parts
    for (const pages of collected) {
      native.settle(
        pages.filter(page => page <= databasePages),
        true,
      )
      native.settle(
        pages.filter(page => page > databasePages),
        false,
      )
    }
  }

  /** Lets an upload of this node take every page that waits for a root of the primary. */
  releasePages(): void {
    const { waiting } = this
    this.waiting = null
    for (const pages of waiting?.pages ?? []) this.parts.native.settle(pages, false)
  }
}
