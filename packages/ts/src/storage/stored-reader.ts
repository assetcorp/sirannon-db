import { setTimeout as delay } from 'node:timers/promises'
import type { SQLiteDriver } from '../core/driver/types.js'
import type { StorageReader } from '../core/storage/engine.js'
import { StorageError } from '../core/storage/errors.js'
import type { ResolvedStorage } from '../core/storage/options.js'
import type { StorageStatus } from '../core/storage/types.js'
import { FailureLog } from './failure-log.js'
import { type RootProof, rootProof } from './format.js'
import { type HostedDatabase, hostedDriver } from './hosted-driver.js'
import {
  FILES_REPLACED_CODE,
  FILES_REPLACED_NUMBER,
  NATIVE_OPEN,
  type NativePages,
  type NativePagesConstructor,
  sqliteNumberOf,
  withNativeFailures,
} from './native-pages.js'
import { ReadOnlyFiles } from './read-only-files.js'
import { hasReplacement } from './replacement-files.js'
import type { SharedStorage } from './shared-storage.js'
import type { StoreClient } from './store-client.js'
import { pageMapPath, sizeOf } from './stored-paths.js'

const LONGEST_REPLACEMENT_MS = 10_000
const REPLACEMENT_CHECK_MS = 20
const OPEN_TRIES = 3
const CANNOT_OPEN_NUMBER = 14
const NOT_A_DATABASE_CODE = 'SQLITE_NOTADB'

/**
 * What {@link StoredReader} needs to read a database that another process keeps in an object store.
 *
 * @internal
 */
export interface StoredReaderParts extends Pick<HostedDatabase, 'base' | 'startHost' | 'path' | 'encryptionKey'> {
  Native: NativePagesConstructor
  client: StoreClient
  shared: SharedStorage
  options: ResolvedStorage
  /** The reader calls this once it closes. */
  onClosed: () => void
}

/**
 * Reads the files of a stored database while another process writes to it. The reader uses each page that is on disk,
 * and keeps the pages that it fetches in a temporary file, so that it leaves the files of the other process unchanged.
 *
 * @internal
 */
export class StoredReader implements StorageReader {
  readonly driver: SQLiteDriver
  private files: ReadOnlyFiles | null = null
  private preparing: Promise<void> | null = null
  private closed = false
  private readonly failures = new FailureLog()

  constructor(private readonly parts: StoredReaderParts) {
    const { base, startHost, path, encryptionKey, shared } = parts
    this.driver = hostedDriver({
      ...{ base, startHost, path, encryptionKey },
      readers: shared.readers,
      writers: shared.writers,
      lastFailure: () => this.failures.lastFetch,
      replaceable: {
        open: connect => this.connect(connect),
        isReplaced: error => this.explains(error),
      },
    })
  }

  get path(): string {
    return this.parts.path
  }

  get isStored(): boolean {
    return this.files !== null
  }

  /**
   * Finds the files that hold the database, and waits while the other process replaces them.
   *
   * @throws A `StorageError` with `STORAGE_UNAVAILABLE` when the path holds no database, and when the replacement lasts
   * too long.
   */
  prepare(): Promise<void> {
    if (this.closed) return Promise.reject(this.closedError())
    if (this.files !== null && !this.files.isReplaced) return Promise.resolve()
    this.preparing ??= this.findFiles().finally(() => {
      this.preparing = null
    })
    return this.preparing
  }

  private closedError(): StorageError {
    return new StorageError(`The database at ${this.path} is closed`, 'STORAGE_CONFLICT')
  }

  private async connect<T>(open: () => Promise<T>): Promise<T> {
    for (let attempt = 1; ; attempt++) {
      await this.prepare()
      const { files } = this
      try {
        return await open()
      } catch (err) {
        if (attempt === OPEN_TRIES || !this.hasLost(files)) throw err
      }
    }
  }

  private hasLost(files: ReadOnlyFiles | null): boolean {
    return files === null ? this.parts.Native.isStored(this.path) : files.isReplaced
  }

  private explains(error: unknown): boolean {
    const { code } = (error ?? {}) as { code?: unknown }
    if (code === FILES_REPLACED_CODE) return true
    return code === NOT_A_DATABASE_CODE && this.files === null && this.parts.Native.isStored(this.path)
  }

  private async findFiles(): Promise<void> {
    const deadline = performance.now() + LONGEST_REPLACEMENT_MS
    this.closeFiles()
    while (!(await this.openFiles())) {
      if (this.closed) throw this.closedError()
      if (performance.now() > deadline) {
        throw new StorageError(
          `The files at ${this.path} are incomplete, so open the database in the process that writes to it first`,
          'STORAGE_UNAVAILABLE',
        )
      }
      await delay(REPLACEMENT_CHECK_MS)
    }
  }

  private async openFiles(): Promise<boolean> {
    const { path, parts } = this
    if (await hasReplacement(path)) return false
    const hasMap = (await sizeOf(pageMapPath(path))) !== null
    if ((await sizeOf(path)) === null) {
      if (hasMap) return false
      throw new StorageError(
        `The disk holds no database at ${path}, so open the database in the process that writes to it first`,
        'STORAGE_UNAVAILABLE',
      )
    }
    if (!parts.Native.isStored(path)) return !hasMap
    const proof = await this.currentProof()
    const files = await this.openNative(proof)
    if (files === null) return false
    try {
      if (!(await hasReplacement(path)) && !this.closed) {
        await files.basis()
        files.native.limitCache(parts.options.cacheBytes)
        this.files = files
        return true
      }
    } catch (err) {
      if (sqliteNumberOf(err) !== FILES_REPLACED_NUMBER) {
        await files.native.close()
        throw err
      }
    }
    await files.native.close()
    return false
  }

  private async currentProof(): Promise<RootProof> {
    const key = await this.parts.encryptionKey?.()
    const proof = rootProof(key ?? null)
    key?.fill(0)
    return proof
  }

  private async openNative(proof: RootProof): Promise<ReadOnlyFiles | null> {
    const { path, parts } = this
    const { Native, client, shared } = parts
    let serve = (): void => {}
    let native: NativePages
    try {
      native = await withNativeFailures(path, () => new Native(path, NATIVE_OPEN.readOnly, 0, 0, () => serve()))
    } catch (err) {
      const number = sqliteNumberOf(err)
      if (number === FILES_REPLACED_NUMBER || number === CANNOT_OPEN_NUMBER) return null
      throw err
    }
    const files = new ReadOnlyFiles({ path, native, client, proof, cache: shared.blocks }, failure =>
      this.noteFetch(files, failure),
    )
    serve = files.fetcher.serveRequests
    return files
  }

  private noteFetch(files: ReadOnlyFiles, failure: unknown): void {
    if (this.files !== files || files.isReplaced) return
    this.failures.noteFetch(failure)
    const { shared } = this.parts
    shared.cachedBytes.set(this, files.fetchedBytes)
    shared.onCacheGrowth()
  }

  status(): StorageStatus | null {
    const { files, failures } = this
    if (files === null) return null
    const { latest } = failures
    return {
      state: files.phase,
      uploadedPiece: files.uploadedPiece,
      pendingBytes: 0,
      cachedBytes: files.fetchedBytes,
      ...(latest ? { lastError: { ...latest } } : {}),
    }
  }

  async clearCache(): Promise<number> {
    const { files } = this
    if (files === null) return 0
    const freed = files.fetchedBytes
    files.native.limitCache(0)
    files.native.limitCache(this.parts.options.cacheBytes)
    this.parts.shared.cachedBytes.set(this, 0)
    return freed
  }

  /** Fails every statement that waits for a page, because the process ends. */
  abandon(): void {
    this.files?.native.abandon()
  }

  private closeFiles(): void {
    this.files?.native.close().catch(() => undefined)
    this.files = null
    this.parts.shared.cachedBytes.set(this, 0)
  }

  async close(): Promise<void> {
    if (this.closed) return
    this.closed = true
    await this.preparing?.catch(() => undefined)
    this.closeFiles()
    this.parts.onClosed()
  }
}
