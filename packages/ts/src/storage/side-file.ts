import type { SQLiteDriver } from '../core/driver/types.js'
import { CacheTrimmer } from './cache-limits.js'
import { describeFailure } from './failure-log.js'
import { type HostedDatabase, hostedDriver } from './hosted-driver.js'
import { type NativePages, type NativePagesConstructor, withNativeFailures } from './native-pages.js'
import { PageFetcher, writerBasis } from './page-fetcher.js'
import type { PageIndex } from './page-index.js'
import type { SharedStorage } from './shared-storage.js'
import type { StoreClient } from './store-client.js'
import type { ThreadSet } from './worker-threads.js'

/**
 * What {@link SideFile} needs to open a stored file next to a database.
 *
 * @internal
 */
export interface SideFileParts extends Pick<HostedDatabase, 'base' | 'startHost' | 'path' | 'encryptionKey'> {
  Native: NativePagesConstructor
  /** How the native layer opens the file. */
  mode: number
  pageSize: number
  pages: number
  client: StoreClient
  shared: SharedStorage
  /** The threads of the connections to the file. */
  threads: ThreadSet
  /** Returns the index of the pages that the store holds. */
  index: () => PageIndex
  /** Returns the most bytes of uploaded pages that stay on disk. */
  cacheBytes: () => number
}

/**
 * A stored file next to a database, which an operation such as a key change reads or writes. The disk holds only the
 * pages in use, as it does for the database.
 *
 * @internal
 */
export class SideFile {
  /** The driver whose connections fetch absent pages from the store. */
  readonly driver: SQLiteDriver
  readonly fetcher: PageFetcher
  private readonly trimmer: CacheTrimmer
  private failure: string | null = null
  private closing: Promise<void> | null = null

  private constructor(
    private readonly parts: SideFileParts,
    readonly native: NativePages,
  ) {
    const { base, startHost, path, threads, encryptionKey, client, index } = parts
    this.fetcher = new PageFetcher(
      client,
      native,
      () => writerBasis(index()),
      failure => {
        this.noteFailure(failure)
        this.noteCache()
      },
    )
    this.trimmer = new CacheTrimmer(native, index, page => this.fetcher.isFetching(page))
    this.driver = hostedDriver({
      base,
      startHost,
      path,
      readers: threads,
      writers: threads,
      encryptionKey,
      keepsJournalMode: true,
      lastFailure: () => this.failure,
    })
  }

  /**
   * Opens a stored file.
   *
   * @param parts - The path, the store, and the limits.
   * @returns The file.
   */
  static async open(parts: SideFileParts): Promise<SideFile> {
    const { Native, path, mode, pageSize, pages } = parts
    let serve = (): void => {}
    const native = await withNativeFailures(path, () => new Native(path, mode, pageSize, pages, () => serve()))
    const file = new SideFile(parts, native)
    serve = () => {
      if (file.closing === null) file.fetcher.serveRequests()
    }
    return file
  }

  get path(): string {
    return this.parts.path
  }

  /**
   * Keeps the failure that explains why a statement stops.
   *
   * @param failure - The failure, or `null` after a success.
   */
  noteFailure(failure: unknown): void {
    this.failure = failure === null ? null : describeFailure(failure).message
  }

  /** Counts the uploaded pages on disk, and removes some of them above the limit. */
  noteCache(): void {
    if (this.closing !== null) return
    const { shared, cacheBytes } = this.parts
    const { stored, pageSize } = this.native.status()
    const bytes = stored * pageSize
    shared.cachedBytes.set(this, bytes)
    if (bytes > cacheBytes()) {
      this.trimmer.trim(cacheBytes()).then(
        () => this.countCache(),
        () => undefined,
      )
    }
    shared.onCacheGrowth()
  }

  /** Removes uploaded pages above the limit from disk, and resolves once the disk is within it. */
  async trimCache(): Promise<void> {
    await this.trimmer.trim(this.parts.cacheBytes())
    this.countCache()
  }

  private countCache(): void {
    if (this.closing !== null) return
    const { stored, pageSize } = this.native.status()
    this.parts.shared.cachedBytes.set(this, stored * pageSize)
  }

  /** Fails every statement that waits for a page or for an upload. */
  abandon(): void {
    if (this.closing === null) this.native.abandon()
  }

  /** Closes the file after the last connection to it closes. */
  close(): Promise<void> {
    this.closing ??= this.release()
    return this.closing
  }

  private async release(): Promise<void> {
    try {
      await this.fetcher.settled()
      await this.trimmer.stop()
    } finally {
      this.parts.shared.cachedBytes.set(this, 0)
      await this.native.close()
    }
  }
}
