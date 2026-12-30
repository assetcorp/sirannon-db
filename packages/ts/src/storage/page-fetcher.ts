import { StorageError } from '../core/storage/errors.js'
import { DIGEST_BYTES, INTERIOR_ENTRY_BYTES, pageDigest } from './format.js'
import { fetchFailureNumber, type NativePages } from './native-pages.js'
import type { PageIndex } from './page-index.js'
import type { StoreClient } from './store-client.js'

const LONGEST_GAP_BYTES = 64 * 1024
const MOST_RANGE_BYTES = 4 * 1024 * 1024

const NEWER_ROOT_TRIES = 5

/**
 * The root through which a fetch finds its pages.
 *
 * @internal
 */
export interface FetchBasis {
  /** The index of the newest root, or `null` before the first one. */
  index: PageIndex | null
  /** What {@link NativePages.readRemovals} returns before the root is read. */
  removals: bigint
  /** Whether the native layer keeps fetched pages that a newer root can confirm without another request. */
  keepsFetched: boolean
}

/**
 * Returns the basis of a fetch in the process that writes to the database, whose newest root describes every absent page.
 *
 * @param index - The index of the newest root, or `null` before the first one.
 * @returns The basis.
 * @internal
 */
export function writerBasis(index: PageIndex | null): FetchBasis {
  return { index, removals: 0n, keepsFetched: false }
}

interface LocatedPage {
  page: number
  piece: number
  offset: number
  digest: Buffer
}

function corruptPage(name: string, page: number): StorageError {
  return new StorageError(`Page ${page} of '${name}' in the object store fails its check`, 'STORAGE_CORRUPT')
}

/**
 * Reads pages from the positions in their index entries, with one request for pages that are near each other, and
 * checks each page. A page that fails its check costs one more request before the read fails.
 *
 * @param client - The client of the database.
 * @param pageSize - The page size of the database.
 * @param pages - The pages, each with its index entry.
 * @returns The bytes of each page, in the order of `pages`.
 * @throws A `StorageError` with `STORAGE_CORRUPT` when a page fails its check twice.
 * @internal
 */
export async function readPages(
  client: StoreClient,
  pageSize: number,
  pages: readonly { page: number; entry: Buffer }[],
): Promise<Buffer[]> {
  const located = pages.map(({ page, entry }) => locate(page, entry))
  const contents = new Map<number, Buffer>()
  await Promise.all(
    groupByRange(located, pageSize).map(async range => {
      const bytes = await readRange(client, range, pageSize)
      for (const [i, { page, piece, offset, digest }] of range.entries()) {
        let content = bytes.subarray(i * pageSize, (i + 1) * pageSize)
        if (!pageDigest(page, content).equals(digest)) content = await client.readRange(piece, offset, pageSize)
        if (!pageDigest(page, content).equals(digest)) throw corruptPage(client.name, page)
        contents.set(page, content)
      }
    }),
  )
  return pages.map(({ page }) => contents.get(page) ?? Buffer.alloc(0))
}

function locate(page: number, entry: Buffer): LocatedPage {
  return { page, piece: entry.readUInt32BE(0), offset: entry.readUInt32BE(4), digest: entry.subarray(8) }
}

function groupByRange(pages: readonly LocatedPage[], pageSize: number): LocatedPage[][] {
  const sorted = [...pages].sort((a, b) => a.piece - b.piece || a.offset - b.offset)
  const ranges: LocatedPage[][] = []
  let current: LocatedPage[] = []
  for (const page of sorted) {
    const first = current[0]
    const last = current.at(-1)
    const joins =
      first !== undefined &&
      last !== undefined &&
      last.piece === page.piece &&
      page.offset - last.offset - pageSize <= LONGEST_GAP_BYTES &&
      page.offset + pageSize - first.offset <= MOST_RANGE_BYTES
    if (joins) current.push(page)
    else {
      current = [page]
      ranges.push(current)
    }
  }
  return ranges
}

async function readRange(client: StoreClient, range: readonly LocatedPage[], pageSize: number): Promise<Buffer> {
  const first = range[0]
  const last = range.at(-1)
  if (!first || !last) return Buffer.alloc(0)
  const bytes = await client.readRange(first.piece, first.offset, last.offset + pageSize - first.offset)
  if (bytes.length === range.length * pageSize) return bytes
  return Buffer.concat(
    range.map(({ offset }) => bytes.subarray(offset - first.offset, offset - first.offset + pageSize)),
  )
}

/**
 * Fetches the pages that SQLite needs and the disk lacks. Two statements that need the same page share one request.
 *
 * @internal
 */
export class PageFetcher {
  private readonly inFlight = new Map<number, Promise<void>>()
  private readonly running = new Set<Promise<void>>()

  /**
   * @param client - The client of the database.
   * @param native - The native layer that receives the pages.
   * @param basis - Returns the newest root.
   * @param onSettled - Receives the failure of each fetch, or `null` when it succeeds.
   */
  constructor(
    private readonly client: StoreClient,
    private readonly native: NativePages,
    private readonly basis: () => FetchBasis | Promise<FetchBasis>,
    private readonly onSettled: (failure: unknown) => void,
  ) {}

  /** Starts a fetch for every page that a statement waits for. */
  readonly serveRequests = (): void => {
    const requests = this.native.takeRequests()
    for (let at = 0; at < requests.length; ) {
      const wanted = requests[at] ?? 0
      const total = requests[at + 1] ?? 0
      const first = at + 2
      const pages = requests.subarray(first, first + total)
      const awaited = pages.slice(0, wanted)
      this.start(awaited).then(
        () => this.native.recheck(awaited),
        error => this.native.fail(awaited, fetchFailureNumber(error)),
      )
      if (total > wanted) this.start(pages.subarray(wanted)).catch(() => undefined)
      at = first + total
    }
  }

  /** Returns whether a fetch of a page is under way, during which the page stays on disk. */
  isFetching(page: number): boolean {
    return this.inFlight.has(page)
  }

  /** Resolves once every fetch that this call finds under way settles, so that no request uses an older root. */
  async settled(): Promise<void> {
    await Promise.allSettled([...this.running])
  }

  /**
   * Fetches pages and installs them on disk.
   *
   * @param pages - The page numbers. The native layer ignores the bytes of a page that is on disk.
   * @param allInterior - Whether every page holds the paths to rows, so that Sirannon removes it from disk last.
   * @returns A promise that rejects when one of the pages cannot arrive.
   */
  async start(pages: ArrayLike<number>, allInterior = false): Promise<void> {
    const waits = new Set<Promise<void>>()
    const missing: number[] = []
    for (const page of Array.from(pages)) {
      const fetching = this.inFlight.get(page)
      if (fetching) waits.add(fetching)
      else missing.push(page)
    }
    if (missing.length > 0) waits.add(this.fetch(missing, allInterior))
    await Promise.all(waits)
  }

  private fetch(pages: readonly number[], allInterior: boolean): Promise<void> {
    const fetching = this.loadNewest(this.basis(), pages, allInterior)
      .then(
        () => this.onSettled(null),
        error => {
          this.onSettled(error)
          throw error
        },
      )
      .finally(() => {
        for (const page of pages) this.inFlight.delete(page)
        this.running.delete(fetching)
      })
    for (const page of pages) this.inFlight.set(page, fetching)
    this.running.add(fetching)
    return fetching
  }

  private async loadNewest(
    first: FetchBasis | Promise<FetchBasis>,
    pages: readonly number[],
    allInterior: boolean,
  ): Promise<void> {
    let basis = await first
    for (let attempt = 1; ; attempt++) {
      try {
        await this.load(basis, pages, allInterior)
        return
      } catch (err) {
        const newer = await this.basis()
        if (attempt === NEWER_ROOT_TRIES || newer.index === basis.index) throw err
        basis = newer
      }
    }
  }

  private async load(basis: FetchBasis, pages: readonly number[], allInterior: boolean): Promise<void> {
    const { index } = basis
    if (index === null)
      throw new StorageError(`The object store holds no root of '${this.client.name}'`, 'STORAGE_CORRUPT')
    const located = await Promise.all(
      pages.map(async page => {
        const entry = await index.pageEntry(page)
        if (entry !== null && entry.readUInt32BE(0) !== 0) return locate(page, entry)
        throw new StorageError(
          `The root of '${this.client.name}' has no position for page ${page} among its ${index.root.pages} pages`,
          'STORAGE_CORRUPT',
        )
      }),
    )
    const pageSize = index.root.pageSize
    const missing = basis.keepsFetched ? this.withoutKept(located, basis.removals) : located
    await Promise.all(
      groupByRange(missing, pageSize).map(range => this.installRange(range, pageSize, allInterior, basis.removals)),
    )
  }

  private withoutKept(located: readonly LocatedPage[], removals: bigint): LocatedPage[] {
    const pages = Uint32Array.from(located, ({ page }) => page)
    const kept = this.native.keepUnchanged(pages, Buffer.concat(located.map(({ digest }) => digest)), removals)
    return located.filter((_, i) => kept[i] !== 1)
  }

  private async installRange(
    range: readonly LocatedPage[],
    pageSize: number,
    allInterior: boolean,
    removals: bigint,
  ): Promise<void> {
    let remaining = range
    for (let attempt = 0; remaining.length > 0; attempt++) {
      const bytes = await readRange(this.client, remaining, pageSize)
      const failed = await this.install(remaining, bytes, allInterior, removals)
      remaining = remaining.filter((_, i) => failed[i] !== 0)
      if (attempt > 0 && remaining[0]) throw corruptPage(this.client.name, remaining[0].page)
    }
  }

  private install(
    range: readonly LocatedPage[],
    bytes: Buffer,
    allInterior: boolean,
    removals: bigint,
  ): Promise<Buffer> {
    const pageSize = bytes.length / range.length
    const ordered = range.map((located, at) => ({ ...located, at })).sort((a, b) => a.page - b.page)
    const inOrder = ordered.every(({ at }, i) => at === i)
    const data = inOrder
      ? bytes
      : Buffer.concat(ordered.map(({ at }) => bytes.subarray(at * pageSize, (at + 1) * pageSize)))
    const digests = Buffer.concat(
      ordered.map(({ digest }) => digest),
      range.length * DIGEST_BYTES,
    )
    return this.native
      .install(
        Uint32Array.from(ordered, ({ page }) => page),
        data,
        digests,
        allInterior,
        removals,
      )
      .then(failed => {
        if (inOrder) return failed
        const byRange = Buffer.alloc(range.length)
        for (const [i, { at }] of ordered.entries()) byRange[at] = failed[i] ?? 1
        return byRange
      })
  }

  /**
   * Fetches the interior pages of the newest root, so that a later lookup needs only the page with its row.
   *
   * @param maxBytes - The most bytes to fetch. A database whose interior pages take more fetches them as statements
   * need them.
   */
  async fetchInteriorPages(maxBytes: number): Promise<void> {
    const { index } = await this.basis()
    if (index === null || index.root.interiorCount * index.root.pageSize > maxBytes) return
    const entries = await index.interiorEntries()
    const pages: number[] = []
    for (let at = 0; at < entries.length; at += INTERIOR_ENTRY_BYTES) pages.push(entries.readUInt32BE(at))
    if (pages.length > 0) await this.start(pages, true)
  }
}
