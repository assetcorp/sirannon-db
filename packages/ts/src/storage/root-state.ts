import { StorageError } from '../core/storage/errors.js'
import type { GroupRoot } from '../core/storage/group.js'
import { decodeRoot, encodeRoot, type PieceRecord, type RootProof, type StoredRoot, TRAILER_BYTES } from './format.js'
import { type LocalState, reservedWriter, writeLocalState } from './local-state.js'
import { type BlockCache, PageIndex } from './page-index.js'
import { encodePieceEnd } from './piece-format.js'
import { PieceTable } from './piece-table.js'
import { type PieceAuthor, PieceTaken, storePiece } from './piece-writer.js'
import { type FoundRoot, readTrailer } from './root-discovery.js'
import type { ListedPiece, StoreClient } from './store-client.js'
import { WriterProof } from './writer-proof.js'

const INDEX_CHECK_TRIES = 5

/**
 * The newest root that a node verifies, in memory and in the state file next to the database, with the pieces that the
 * store holds for it.
 *
 * @internal
 */
export class RootState {
  private current: PageIndex
  private pieces: PieceTable
  private highestTried = -1
  private indicesChecked = false
  private lastChange: Promise<void> = Promise.resolve()
  private lastUpload: Promise<unknown> = Promise.resolve()
  private readonly reserved = new Set<number>()
  private readonly writerProof = new WriterProof()
  private saved: LocalState

  /**
   * @param client - The client of the database.
   * @param cache - The cache of index blocks.
   * @param path - The path of the database file.
   * @param proof - The function that checks and proves roots.
   * @param local - The recorded state, which holds a root.
   */
  constructor(
    private readonly client: StoreClient,
    private readonly cache: BlockCache,
    private readonly path: string,
    readonly proof: RootProof,
    protected local: LocalState,
  ) {
    if (local.root === null) {
      throw new StorageError(`The state file of ${path} holds no root`, 'STORAGE_CORRUPT')
    }
    this.saved = local
    const root = decodeRoot(local.root, proof)
    this.current = new PageIndex(client, cache, root)
    this.pieces = new PieceTable(root.pieces)
    if (local.rootPiece !== null && !root.pieces.some(({ piece }) => piece === local.rootPiece)) {
      this.pieces.setLength(local.rootPiece, local.root.length + TRAILER_BYTES)
    }
  }

  /** The recorded state of this node. */
  get recorded(): LocalState {
    return this.local
  }

  /** Whether each upload stores a root in its last piece. */
  get writesRoots(): boolean {
    return true
  }

  /** Whether the uploads belong to a file that is yet to take the place of the database. */
  get isReplacement(): boolean {
    return false
  }

  /** The index of the newest root. */
  get index(): PageIndex {
    return this.current
  }

  /** The newest root. */
  get root(): StoredRoot {
    return this.current.root
  }

  /** The piece that holds the newest root. */
  get rootPiece(): number {
    return this.local.rootPiece ?? 0
  }

  /** The position of the newest root, which another node of a replication group can read it from. */
  get position(): GroupRoot {
    const { rootPiece, root } = this
    const { order, commitId } = root
    return { piece: rootPiece, byteLength: this.pieces.lengthOf(rootPiece), order, commitId }
  }

  /**
   * Returns whether a process of this node is a writer.
   *
   * @param writerId - The identifier of the writer in a piece.
   */
  isOwnWriter(writerId: string): boolean {
    return this.local.writers.some(({ id }) => id === writerId)
  }

  /** Whether the state file holds the newest root. It holds an earlier one after a failure of the disk. */
  get isSaved(): boolean {
    return this.saved.root === this.local.root
  }

  /** The piece that holds the root in the state file, from which this node starts after a restart. */
  get savedRootPiece(): number {
    return this.saved.rootPiece ?? 0
  }

  /** The bytes of each piece that the newest root uses. */
  get table(): PieceTable {
    return this.pieces
  }

  /** The first index that this node can write to. */
  get nextPiece(): number {
    return this.local.nextPiece
  }

  /** The term of this writer. */
  get term(): bigint {
    return this.local.term
  }

  /** Whether the database is moving into the mode, is in it, or is moving out of it. */
  get phase(): LocalState['phase'] {
    return this.local.phase
  }

  /** The random identifier of the stored database. */
  get databaseId(): string {
    return this.local.databaseId
  }

  /**
   * Calls a function that replaces the epoch of the change log, when this node starts from a root of another disk.
   *
   * @param renew - Commits the new epoch. The next open calls it again unless the disk records its success.
   */
  async renewEpoch(renew: () => Promise<void>): Promise<void> {
    if (!this.local.needsNewEpoch) return
    await renew()
    await this.inTurn(() => this.save({ needsNewEpoch: false }))
  }

  /**
   * Records a new phase or a new term durably.
   *
   * @param change - The fields to replace.
   */
  record(change: Partial<Pick<LocalState, 'phase' | 'term'>>): Promise<void> {
    return this.inTurn(async () => {
      await this.save(change)
      if (change.term !== undefined) this.indicesChecked = false
    })
  }

  /**
   * Writes the state file, and then makes the same change in memory.
   *
   * @param change - The fields to replace.
   */
  protected async save(change: Partial<LocalState>): Promise<void> {
    const saved = { ...this.local, ...change }
    await writeLocalState(this.path, saved)
    this.saved = saved
    this.local = { ...this.local, ...change }
  }

  private inTurn(change: () => Promise<void>): Promise<void> {
    const result = this.lastChange.then(change)
    this.lastChange = result.catch(() => undefined)
    return result
  }

  /**
   * Records an index durably before a request to store a piece there, so that a later open recognises the pieces that a
   * crash leaves in flight. The disk holds several indices ahead, so most calls write nothing.
   *
   * @param writerId - The identifier of this writer.
   * @param piece - The index.
   */
  reserve(writerId: string, piece: number): Promise<void> {
    return this.inTurn(async () => {
      if (this.saved.writers.some(({ id, lastPiece }) => id === writerId && lastPiece >= piece)) return
      const others = this.local.writers.filter(({ id }) => id !== writerId)
      await this.save({ writers: [...others, reservedWriter(writerId, piece)] })
    })
  }

  /**
   * Makes every index up to {@link RootState.nextPiece} hold a piece, after a stopped upload or a restart. An index
   * without a piece takes an empty one, so a late request of the stopped upload cannot store its piece there.
   *
   * @param author - The term and the identifier of this writer.
   * @throws A `StorageError` with `STORAGE_CONFLICT` when another node writes to the database.
   */
  async checkIndices(author: PieceAuthor): Promise<void> {
    this.writerProof.start()
    if (this.indicesChecked) return
    for (let attempt = 1; ; attempt++) {
      try {
        this.writerProof.start()
        await this.fillIndices(author)
        this.indicesChecked = true
        this.writerProof.confirm()
        return
      } catch (err) {
        if (!(err instanceof PieceTaken)) throw err
        if (attempt === INDEX_CHECK_TRIES) throw this.conflict(err)
      }
    }
  }

  /**
   * Confirms, after an upload stores its root, that no other writer has a later piece. The call lists the store only
   * when the last confirmation is minutes old, because another node can take over the database and delete its first piece
   * in that time.
   *
   * @param piece - The piece that holds the root.
   * @param author - The term and the identifier of this writer.
   * @throws A `StorageError` with `STORAGE_CONFLICT` when another node writes to the database.
   */
  async confirmNewest(piece: number, author: PieceAuthor): Promise<void> {
    if (!this.writerProof.lasts) {
      this.writerProof.start()
      await this.refuseOtherWriters(
        (await this.client.list()).filter(({ index }) => index > piece),
        author,
      )
    }
    this.writerProof.confirm()
  }

  private async refuseOtherWriters(later: readonly ListedPiece[], author: PieceAuthor): Promise<void> {
    for (const piece of later) {
      const { term, writerId } = await readTrailer(this.client, piece)
      if (!this.isOwnWriter(writerId) && term >= author.term) throw this.conflict()
    }
  }

  private conflict(cause?: unknown): StorageError {
    return new StorageError(
      `Another node writes to '${this.client.name}' in the object store, so this node refuses writes to it`,
      'STORAGE_CONFLICT',
      cause,
    )
  }

  private async fillIndices(author: PieceAuthor): Promise<void> {
    const listed = await this.client.list()
    const later = listed.filter(({ index }) => index >= this.local.nextPiece)
    await this.refuseOtherWriters(later, author)
    if (!listed.some(({ index }) => index === this.rootPiece)) {
      throw new StorageError(
        `The object store lacks piece ${this.rootPiece} of '${this.client.name}', which holds the newest root of this node`,
        'STORAGE_CORRUPT',
      )
    }
    const taken = new Set(later.map(({ index }) => index))
    const highest = Math.max(this.highestTried, later.at(-1)?.index ?? -1)
    for (let index = this.local.nextPiece; index <= highest; index++) {
      if (taken.has(index)) continue
      const empty = encodePieceEnd([], null, author.term, author.writerId)
      await this.reserve(author.writerId, index)
      await storePiece(this.client, index, empty)
      this.pieces.setLength(index, empty.length)
    }
    for (const { index, byteLength } of later) this.pieces.setLength(index, byteLength)
    this.local = { ...this.local, nextPiece: Math.max(this.local.nextPiece, highest + 1) }
  }

  /**
   * Starts an upload after the ones under way end, so that two uploads never take the same index.
   *
   * @param upload - The upload.
   * @returns What the upload returns.
   */
  exclusively<T>(upload: () => Promise<T>): Promise<T> {
    const result = this.lastUpload.then(upload)
    this.lastUpload = result.catch(() => undefined)
    return result
  }

  /** The pieces that neither the newest root nor a replacement of the database uses. */
  get unusedPieces(): number[] {
    return this.pieces.unused().filter(piece => piece !== this.rootPiece && !this.reserved.has(piece))
  }

  /**
   * Keeps the pieces of a replacement in the store.
   *
   * @param records - The bytes of each piece that the replacement uses.
   * @param nextPiece - The first index after them.
   */
  reservePieces(records: readonly PieceRecord[], nextPiece: number): void {
    this.reserved.clear()
    for (const { piece, byteLength, liveBytes } of records) {
      this.pieces.setLength(piece, byteLength)
      if (liveBytes > 0) this.reserved.add(piece)
    }
    this.local = { ...this.local, nextPiece: Math.max(this.local.nextPiece, nextPiece) }
  }

  /** Lets a later upload delete the pieces of a replacement that ends. */
  releaseReservedPieces(): void {
    this.reserved.clear()
  }

  /**
   * Returns the state of a node whose replacement of the database is complete on disk, before the store holds a root
   * of it. The next upload deletes the pieces that only the replaced database uses.
   *
   * @param root - The pages of the replacement that the store holds.
   * @param proof - The function that proves the roots of the replacement.
   * @returns The state.
   */
  replacedBy(root: StoredRoot, proof: RootProof): LocalState {
    const pieces = new Map(this.pieces.records().map(record => [record.piece, { ...record, liveBytes: 0 }]))
    for (const record of root.pieces) pieces.set(record.piece, record)
    const sorted = [...pieces.values()].sort((a, b) => a.piece - b.piece)
    return { ...this.local, root: encodeRoot({ ...root, pieces: sorted, holds: this.root.holds }, proof) }
  }

  /**
   * Makes the next upload check the pieces in the store, after a stopped upload or a new client of the store.
   *
   * @param highestPiece - The highest index of the stopped upload, or `-1` when no upload stops.
   */
  noteStopped(highestPiece = -1): void {
    this.highestTried = Math.max(this.highestTried, highestPiece)
    this.indicesChecked = false
  }

  /**
   * Makes a root the newest one.
   *
   * @param found - The root, its piece, and its encoded bytes.
   * @param table - The bytes of each piece that the root uses.
   * @param writerId - The identifier of this writer, or `null` for a root of another node.
   * @throws The error of the disk when the state file cannot take the root. The root in memory is the new one even
   * then, so the caller must keep every page and every piece.
   */
  advance(found: FoundRoot, table: PieceTable, writerId: string | null): Promise<void> {
    return this.inTurn(async () => {
      this.take(found, table)
      const { phase, nextPiece, writers } = this.local
      const late = writers.filter(({ id, lastPiece }) => id !== writerId && lastPiece >= nextPiece)
      this.local = {
        ...this.local,
        databaseId: found.root.databaseId,
        phase: phase === 'entering' && found.root.complete ? 'active' : phase,
        writers: writerId === null ? late : [...late, reservedWriter(writerId, nextPiece)],
        rootPiece: found.piece,
        root: found.bytes,
      }
      await this.save({})
    })
  }

  /**
   * Makes an index the newest one in memory.
   *
   * @param found - The description of the pages, and the last piece of the upload.
   * @param table - The bytes of each piece that the index uses.
   */
  protected take(found: FoundRoot, table: PieceTable): void {
    this.current = new PageIndex(this.client, this.cache, found.root)
    this.pieces = table
    this.local = { ...this.local, nextPiece: Math.max(this.local.nextPiece, found.piece + 1) }
  }
}
