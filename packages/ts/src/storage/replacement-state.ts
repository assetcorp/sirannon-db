import type { RootProof, StoredRoot } from './format.js'
import type { LocalState } from './local-state.js'
import { type BlockCache, PageIndex } from './page-index.js'
import { PieceTable } from './piece-table.js'
import type { PieceAuthor } from './piece-writer.js'
import { emptyRoot, type FoundRoot } from './root-discovery.js'
import type { RootState } from './root-state.js'
import type { StoreClient } from './store-client.js'
import type { UploadState } from './uploader.js'

/**
 * The page index of a file that replaces a stored database. Its pieces take their indices from the database, and none
 * of them holds a root, so a node that opens the database during the replacement finds the database as it is.
 *
 * @internal
 */
export class ReplacementState implements UploadState {
  readonly writesRoots = false
  private current: PageIndex
  private pieces = new PieceTable([])

  /**
   * @param client - The client of the database.
   * @param cache - The cache of index blocks.
   * @param database - The newest root of the database.
   * @param proof - The function that proves the roots of the replacement.
   */
  constructor(
    private readonly client: StoreClient,
    private readonly cache: BlockCache,
    private readonly database: RootState,
    readonly proof: RootProof,
  ) {
    this.current = new PageIndex(client, cache, emptyRoot(database.databaseId, database.term, false))
  }

  /** The index of the pages that the store holds for the replacement. */
  get index(): PageIndex {
    return this.current
  }

  /** The description of those pages. */
  get root(): StoredRoot {
    return this.current.root
  }

  /** The bytes of each piece that the replacement uses. */
  get table(): PieceTable {
    return this.pieces
  }

  get nextPiece(): number {
    return this.database.nextPiece
  }

  get term(): bigint {
    return this.database.term
  }

  get databaseId(): string {
    return this.database.databaseId
  }

  exclusively<T>(upload: () => Promise<T>): Promise<T> {
    return this.database.exclusively(upload)
  }

  addWriter(writerId: string): Promise<void> {
    return this.database.addWriter(writerId)
  }

  checkIndices(author: PieceAuthor): Promise<void> {
    return this.database.checkIndices(author)
  }

  noteStopped(highestPiece?: number): void {
    this.database.noteStopped(highestPiece)
  }

  /**
   * Makes an index the newest one of the replacement.
   *
   * @param found - The description of the pages, and the last piece of the upload.
   * @param table - The bytes of each piece that the replacement uses.
   */
  async advance(found: FoundRoot, table: PieceTable): Promise<void> {
    this.current = new PageIndex(this.client, this.cache, found.root)
    this.pieces = table
    this.database.reservePieces(table.records(), found.piece + 1)
  }

  /** Returns the state that makes the replacement the database of this node. */
  localState(): LocalState {
    return this.database.replacedBy({ ...this.root, pieces: this.pieces.records() }, this.proof)
  }
}
