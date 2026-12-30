import { StorageError } from '../core/storage/errors.js'
import type { StorageStatus } from '../core/storage/types.js'
import { decodeRoot, type RootProof } from './format.js'
import { type LocalState, parseLocalState, readLocalStateText } from './local-state.js'
import type { NativePages } from './native-pages.js'
import { type FetchBasis, PageFetcher } from './page-fetcher.js'
import { type BlockCache, PageIndex } from './page-index.js'
import type { StoreClient } from './store-client.js'

interface RecordedRoot {
  text: string
  state: LocalState
  index: PageIndex
}

/**
 * The files of a stored database that another process writes to.
 *
 * @internal
 */
export interface ReadOnlyFilesParts {
  path: string
  native: NativePages
  client: StoreClient
  proof: RootProof
  cache: BlockCache
}

/**
 * Fetches absent pages through the newest root that the other process records on disk.
 *
 * @internal
 */
export class ReadOnlyFiles {
  readonly fetcher: PageFetcher
  readonly native: NativePages
  private newest: RecordedRoot | null = null

  /**
   * @param parts - The path, the native layer, and the store.
   * @param onFetched - Receives the failure of each fetch, or `null` when it succeeds.
   */
  constructor(
    private readonly parts: ReadOnlyFilesParts,
    onFetched: (failure: unknown) => void,
  ) {
    this.native = parts.native
    this.fetcher = new PageFetcher(parts.client, parts.native, this.basis, onFetched)
  }

  /** Whether other files take the place of these. */
  get isReplaced(): boolean {
    try {
      this.native.readRemovals()
      return false
    } catch {
      return true
    }
  }

  /**
   * Returns the newest root, with the count of the removals that the other process makes before the root is read. A page
   * that this root describes is at least as new as any page that those removals take from disk.
   *
   * @throws The error of the native layer when other files take the place of these, and a `StorageError` when the root
   * belongs to another name or another key.
   */
  readonly basis = async (): Promise<FetchBasis> => {
    const removals = this.native.readRemovals()
    const text = await readLocalStateText(this.parts.path)
    this.native.readRemovals()
    if (text === null) throw this.withoutRoot()
    const recorded = this.newest?.text === text ? this.newest : this.decode(text)
    this.newest = recorded
    return { index: recorded.index, removals, keepsFetched: true }
  }

  private withoutRoot(): StorageError {
    return new StorageError(`The disk holds no root of the database at ${this.parts.path}`, 'STORAGE_CORRUPT')
  }

  private decode(text: string): RecordedRoot {
    const { path, client, proof, cache } = this.parts
    const state = parseLocalState(path, text)
    if (state.name !== client.name) {
      throw new StorageError(
        `The database at ${path} is stored under '${state.name}', so it cannot open under '${client.name}'`,
        'STORAGE_CONFLICT',
      )
    }
    if (state.root === null) throw this.withoutRoot()
    return { text, state, index: new PageIndex(client, cache, decodeRoot(state.root, proof)) }
  }

  /** The phase of the database at the last fetch. */
  get phase(): StorageStatus['state'] {
    return this.newest?.state.phase ?? 'active'
  }

  /** The piece of the root at the last fetch, or `null` when that root describes an incomplete database. */
  get uploadedPiece(): number | null {
    const { newest } = this
    return newest?.index.root.complete ? newest.state.rootPiece : null
  }

  /** The bytes of the pages that this process fetches and keeps on disk. */
  get fetchedBytes(): number {
    const { stored, pageSize } = this.native.status()
    return stored * pageSize
  }
}
