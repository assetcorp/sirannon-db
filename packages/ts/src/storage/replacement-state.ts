import type { GroupRoot } from '../core/storage/group.js'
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
 * of them holds a complete root, so a node that opens the database during the replacement finds the database as it is.
 *
 * @internal
 */
export class ReplacementState implements UploadState {
  readonly isReplacement = true
  /** Whether the next upload stores a root, from which the replicas of a group can start. */
  writesRoots = false
  private current: PageIndex
  private pieces = new PieceTable([])
  private rootPiece: number | null = null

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
    const empty = emptyRoot(database.databaseId, database.term, false)
    this.current = new PageIndex(client, cache, { ...empty, replacement: true })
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

  reserve(writerId: string, piece: number): Promise<void> {
    return this.database.reserve(writerId, piece)
  }

  checkIndices(author: PieceAuthor): Promise<void> {
    return this.database.checkIndices(author)
  }

  confirmNewest(piece: number, author: PieceAuthor): Promise<void> {
    return this.database.confirmNewest(piece, author)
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
    this.rootPiece = this.writesRoots ? found.piece : null
    this.database.reservePieces(table.records(), found.piece + 1)
  }

  /** The position of the root that the last upload stores, or `null` when that upload stores none. */
  get position(): GroupRoot | null {
    const { pieces, root } = this
    const rootPiece = this.rootPiece
    if (rootPiece === null) return null
    return { piece: rootPiece, byteLength: pieces.lengthOf(rootPiece), order: root.order, commitId: root.commitId }
  }

  /** Returns the state that makes the replacement the database of this node. */
  localState(): LocalState {
    const { database, pieces, root, proof, rootPiece } = this
    const local = database.replacedBy({ ...root, pieces: pieces.records() }, proof)
    return rootPiece === null ? local : { ...local, rootPiece }
  }
}
