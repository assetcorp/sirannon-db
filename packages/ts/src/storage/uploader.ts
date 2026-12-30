import { DraftIndex } from './draft-index.js'
import { DIGEST_BYTES, encodeRoot, PAGE_LEVEL, type PieceHold, rootLength, type StoredRoot } from './format.js'
import type { NativePages } from './native-pages.js'
import { type PageFetcher, readPages } from './page-fetcher.js'
import type { BlockCache } from './page-index.js'
import { type PieceAuthor, PieceTaken, PieceWriter } from './piece-writer.js'
import { readDirectory } from './root-discovery.js'
import type { RootState } from './root-state.js'
import type { StoreClient } from './store-client.js'

const ROUND_BYTES = 16 * 1024 * 1024
const MOST_BACKLOG_BYTES = 1024 * 1024 * 1024
const MOST_REWRITTEN_BYTES = 16 * 1024 * 1024
const UPLOAD_TRIES = 3

/**
 * One committed state whose pages stay unchanged in the file until the upload releases it.
 *
 * @internal
 */
export interface FixedCommit {
  commitId: string
  sequence: bigint
  order: bigint
  pages: number
  release(): Promise<void>
}

/**
 * What the uploader needs from the database that it uploads.
 *
 * @internal
 */
export interface UploadSource {
  /** Copies the write-ahead log into the file, and keeps the file at one commit until the caller releases it. */
  fixCommit(): Promise<FixedCommit>
  /**
   * Confirms that this node can write to the store. A replication group checks the authority of its primary here, and
   * waits until every in-sync member has the commit of the next root.
   *
   * @param commit - The commit of the root that the upload is ready to store, or nothing before the upload starts.
   */
  authorize(commit?: CommitPosition): Promise<void>
}

/**
 * The commit that a connection reads, with the page count of its database.
 *
 * @internal
 */
export type CommitPosition = Omit<FixedCommit, 'release'>

/**
 * The newest index of the file that an {@link Uploader} uploads, and the indices that its pieces can take.
 *
 * @internal
 */
export type UploadState = Pick<
  RootState,
  | 'index'
  | 'root'
  | 'table'
  | 'nextPiece'
  | 'term'
  | 'databaseId'
  | 'proof'
  | 'writesRoots'
  | 'isReplacement'
  | 'exclusively'
  | 'addWriter'
  | 'checkIndices'
  | 'confirmNewest'
  | 'noteStopped'
  | 'advance'
>

interface Draft {
  writer: PieceWriter
  index: DraftIndex
  table: RootState['table']
  collected: Uint32Array[]
  pageSize: number
}

/**
 * Uploads the changed pages of one database, and the root that describes them.
 *
 * @internal
 */
export class Uploader {
  constructor(
    private readonly client: StoreClient,
    private readonly native: NativePages,
    private readonly state: UploadState,
    private readonly cache: BlockCache,
    private readonly fetcher: PageFetcher,
    private readonly writerId: string,
    private readonly removeUnusedPieces: () => Promise<void> = async () => {},
  ) {}

  /** Returns whether the disk holds a change that the store lacks. */
  hasChanges(): boolean {
    const { pending, logFrames, logFramesCopied } = this.native.status()
    return pending > 0 || logFrames > logFramesCopied || !this.state.root.complete
  }

  /**
   * Uploads one committed state. An upload of a database that moves into the mode covers up to 1 GiB of its earlier
   * pages, so the caller repeats it until the root is complete.
   *
   * @param source - The database.
   * @param holds - The holds that the root records.
   */
  upload(source: UploadSource, holds: readonly PieceHold[]): Promise<void> {
    return this.state.exclusively(() => this.uploadInTurn(source, holds))
  }

  private async uploadInTurn(source: UploadSource, holds: readonly PieceHold[]): Promise<void> {
    for (let attempt = 1; ; attempt++) {
      try {
        await this.tryUpload(source, holds)
        break
      } catch (err) {
        if (!(err instanceof PieceTaken) || attempt === UPLOAD_TRIES) throw err
      }
    }
    await this.fetcher.settled()
    await this.removeUnusedPieces()
  }

  private async tryUpload(source: UploadSource, holds: readonly PieceHold[]): Promise<void> {
    await source.authorize()
    const author: PieceAuthor = { term: this.state.term, writerId: this.writerId }
    await this.state.addWriter(this.writerId)
    await this.state.checkIndices(author)
    const firstCommit = this.native.status().pageSize === 0 ? await source.fixCommit() : null
    const pageSize = this.native.status().pageSize
    const table = this.state.table.copy()
    const writer = new PieceWriter(this.client, author, table, this.state.nextPiece)
    const index = new DraftIndex(this.state.index, this.client, this.cache, writer, table, pageSize)
    const draft: Draft = { writer, index, table, collected: [], pageSize }
    try {
      await this.publish(draft, source, holds, firstCommit)
    } catch (err) {
      for (const pages of draft.collected) this.native.settle(pages, false)
      await writer.settle()
      this.state.noteStopped(writer.currentPiece)
      throw err
    }
  }

  private async publish(
    draft: Draft,
    source: UploadSource,
    holds: readonly PieceHold[],
    firstCommit: FixedCommit | null,
  ): Promise<void> {
    const takesBacklog = firstCommit !== null || (await this.collectBeforeCommit(draft))
    const commit = firstCommit ?? (await source.fixCommit())
    try {
      const waitingBytes = this.native.status().pending * draft.pageSize
      for (let bytes = 0; this.state.writesRoots || bytes <= waitingBytes; bytes += ROUND_BYTES) {
        if (!(await this.collectRound(draft, takesBacklog))) break
        await draft.writer.makeRoom()
      }
    } finally {
      await commit.release()
    }
    const { writesRoots, isReplacement, proof } = this.state
    if (takesBacklog && !isReplacement) await this.rewritePieces(draft)
    const complete = takesBacklog && writesRoots && !isReplacement
    const finished = await draft.index.finish(commit.pages, complete)
    await source.authorize(commit)

    const fields: Omit<StoredRoot, 'pieces'> = {
      ...finished,
      complete,
      replacement: !complete && this.state.root.replacement,
      databaseId: this.state.databaseId,
      lineage: this.state.root.lineage,
      term: this.state.term,
      commitId: commit.commitId,
      sequence: commit.sequence,
      order: commit.order,
      pageSize: draft.pageSize,
      holds: [...holds],
    }
    let root: StoredRoot = { ...fields, pieces: [] }
    let bytes: Buffer = Buffer.alloc(0)
    const piece = await draft.writer.finish(
      pieces => (writesRoots ? rootLength(pieces, holds.length) : 0),
      () => {
        root = { ...fields, pieces: draft.table.records() }
        if (!writesRoots) return null
        bytes = encodeRoot(root, proof)
        return bytes
      },
    )
    await this.state.confirmNewest(piece, { term: root.term, writerId: this.writerId })
    await this.state.advance({ piece, root, bytes }, draft.table, this.writerId)
    for (const pages of draft.collected.splice(0)) {
      this.native.settle(
        pages.filter(page => page <= commit.pages),
        true,
      )
      this.native.settle(
        pages.filter(page => page > commit.pages),
        false,
      )
    }
  }

  private async collectBeforeCommit(draft: Draft): Promise<boolean> {
    const { pending, backlog } = this.native.status()
    const freshRounds = Math.ceil(((pending - backlog) * draft.pageSize) / ROUND_BYTES)
    const mostRounds = freshRounds + MOST_BACKLOG_BYTES / ROUND_BYTES
    for (let round = 0; ; round++) {
      const status = this.native.status()
      const waiting = (status.pending - draft.collected.reduce((sum, { length }) => sum + length, 0)) * draft.pageSize
      if (waiting <= ROUND_BYTES) return true
      if (round >= mostRounds) return status.backlog === 0
      if (!(await this.collectRound(draft, true))) return true
      await draft.writer.makeRoom()
    }
  }

  private async collectRound(draft: Draft, withBacklog: boolean): Promise<boolean> {
    const { pageSize, writer } = draft
    if (pageSize === 0) return false
    const { pages, digests, interior, data } = await this.native.collect(ROUND_BYTES / pageSize, true, withBacklog)
    if (pages.length === 0) return false
    draft.collected.push(pages)
    const entries = Array.from(pages, (page, i) =>
      writer.add(
        PAGE_LEVEL,
        page,
        data.subarray(i * pageSize, (i + 1) * pageSize),
        digests.subarray(i * DIGEST_BYTES, (i + 1) * DIGEST_BYTES),
      ),
    )
    await draft.index.setPages(pages, entries, i => interior[i] !== 0)
    return true
  }

  private async rewritePieces(draft: Draft): Promise<void> {
    const firstNewPiece = this.state.nextPiece
    for (const { piece, byteLength } of draft.table.rewritable(MOST_REWRITTEN_BYTES)) {
      if (piece >= firstNewPiece) continue
      const directory = await readDirectory(this.client, { index: piece, byteLength })
      await draft.index.movePiece(piece, directory, pages => readPages(this.client, draft.pageSize, pages))
      await draft.writer.makeRoom()
    }
  }
}
