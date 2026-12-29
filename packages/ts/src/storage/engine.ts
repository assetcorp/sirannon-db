import { dirname, resolve } from 'node:path'
import type { SQLiteDriver } from '../core/driver/types.js'
import type { StorageEngine, StoredDatabase, StoredDatabaseRequest } from '../core/storage/engine.js'
import { StorageError } from '../core/storage/errors.js'
import {
  type ResolvedStorage,
  type ResolvedStorageLimits,
  resolveStorageLimits,
  resolveStorageOptions,
} from '../core/storage/options.js'
import type { StorageLimits } from '../core/storage/types.js'
import { ClosedCaches } from './closed-caches.js'
import { rootProof } from './format.js'
import { hostedDriver } from './hosted-driver.js'
import { loadNativePages, type NativePagesConstructor } from './native-pages.js'
import { openStoredFiles } from './open-stored.js'
import { SharedStorage } from './shared-storage.js'
import { StoreClient } from './store-client.js'
import { StoredFile } from './stored-database.js'

const KEPT_SHARE = 0.9
const PARALLEL_CLOSES = 16
const DEFAULT_WRITER_THREADS = 4

type HostStart = NonNullable<SQLiteDriver['startWriterHost']>

class RegistryStorage implements StorageEngine {
  private readonly shared: SharedStorage
  private readonly databases = new Map<string, StoredFile>()
  private readonly closedCaches: ClosedCaches
  private readonly turns = new Map<string, Promise<void>>()
  private trimming = false
  private ended = false

  constructor(
    private readonly Native: NativePagesConstructor,
    limits: ResolvedStorageLimits,
    writerThreads: number,
  ) {
    this.shared = new SharedStorage(limits, writerThreads, () => this.trimToLimit())
    this.closedCaches = new ClosedCaches(Native, path => this.databases.has(path))
    process.on('exit', this.abandonAll)
  }

  private readonly abandonAll = (): void => {
    for (const database of this.databases.values()) database.abandon()
  }

  private async inTurn<T>(path: string, operation: () => Promise<T>): Promise<T> {
    const result = (this.turns.get(path) ?? Promise.resolve()).then(operation)
    const turn = result.then(
      () => undefined,
      () => undefined,
    )
    this.turns.set(path, turn)
    try {
      return await result
    } finally {
      if (this.turns.get(path) === turn) this.turns.delete(path)
    }
  }

  async open(request: StoredDatabaseRequest): Promise<StoredDatabase> {
    const options = resolveStorageOptions(request.id, request.options)
    const startHost = request.driver.startWriterHost
    if (startHost === undefined) {
      throw new StorageError(
        'Object storage mode needs a driver that opens connections on worker threads',
        'STORAGE_UNSUPPORTED',
      )
    }
    if (this.ended) throw new StorageError('The registry is closed', 'STORAGE_CONFLICT')
    const path = resolve(request.path)
    return this.inTurn(path, () => this.openInTurn({ ...request, path }, options, startHost))
  }

  private async openInTurn(
    request: StoredDatabaseRequest,
    options: ResolvedStorage,
    startHost: HostStart,
  ): Promise<StoredDatabase> {
    const { path } = request
    const held = this.databases.get(path)
    if (held?.isOpen) {
      throw new StorageError(
        `This registry has the database at ${path} open under another identifier`,
        'STORAGE_CONFLICT',
      )
    }
    if (held?.released) await held.released.catch(() => undefined)
    const database = this.databases.get(path) ?? (await this.openFiles(request, options, startHost))
    const driver = hostedDriver({
      base: request.driver,
      startHost,
      path,
      readers: this.shared.readers,
      writers: this.shared.writers,
      encryptionKey: request.encryptionKey,
      lastFailure: database.lastFetchFailure,
    })
    database.open(driver, options)
    return database
  }

  private async openFiles(
    { id, path, encryptionKey }: StoredDatabaseRequest,
    options: ResolvedStorage,
    startHost: HostStart,
  ): Promise<StoredFile> {
    const { shared } = this
    this.closedCaches.scan(dirname(path)).then(
      () => this.trimToLimit(),
      () => undefined,
    )
    const key = encryptionKey === undefined ? null : await encryptionKey()
    const proof = rootProof(key)
    key?.fill(0)
    const client = new StoreClient(options.store, options.name, options.requestTimeoutMs, shared.limiter)
    let serve = (): void => {}
    const files = await openStoredFiles({
      path,
      client,
      cache: shared.blocks,
      proof,
      writerId: shared.writerId,
      Native: this.Native,
      wake: () => serve(),
      openLocalFile: () =>
        startHost(
          path,
          { walMode: true, synchronous: 'full' },
          { pool: shared.writers.pick().pool, writeTimeoutMs: 0, encryptionKey },
        ),
    })
    const database = new StoredFile({
      ...files,
      id,
      path,
      client,
      shared,
      options,
      onReleased: bytesOnDisk => {
        this.databases.delete(path)
        this.closedCaches.add(path, bytesOnDisk)
      },
    })
    serve = database.serveRequests
    this.closedCaches.forget(path)
    this.databases.set(path, database)
    return database
  }

  private get cachedBytes(): number {
    return this.shared.cachedBytes.value + this.closedCaches.bytes
  }

  private trimToLimit(): void {
    const { cacheBytes } = this.shared.limits
    if (this.trimming || this.ended || this.cachedBytes <= cacheBytes) return
    this.trimming = true
    this.trimDownTo(Math.floor(cacheBytes * KEPT_SHARE))
      .catch(() => undefined)
      .finally(() => {
        this.trimming = false
      })
  }

  private async trimDownTo(keptBytes: number): Promise<void> {
    for (const path of this.closedCaches.oldest()) {
      if (this.cachedBytes <= keptBytes || this.ended) return
      await this.clearCache(path).catch(() => undefined)
    }
    for (const database of this.shared.cachedBytes.largest()) {
      const excess = this.cachedBytes - keptBytes
      if (excess <= 0 || this.ended) return
      if (database instanceof StoredFile) await database.shrinkBy(excess).catch(() => undefined)
    }
  }

  clearCache(databasePath: string): Promise<number> {
    const path = resolve(databasePath)
    return this.inTurn(path, async () => {
      const held = this.databases.get(path)
      if (held?.released) await held.released.catch(() => undefined)
      return this.databases.get(path)?.clearCache() ?? this.closedCaches.clear(path)
    })
  }

  async close(): Promise<void> {
    if (this.ended) return
    this.ended = true
    await Promise.all(this.turns.values())
    const databases = [...this.databases.values()]
    for (let at = 0; at < databases.length; at += PARALLEL_CLOSES) {
      await Promise.allSettled(databases.slice(at, at + PARALLEL_CLOSES).map(database => database.end()))
    }
    process.off('exit', this.abandonAll)
  }
}

/**
 * Creates the storage engine of a registry on Node.
 *
 * @param bindingPath - The path of a SQLite build that you compile, or `undefined` for the build in this platform's
 * package.
 * @param limits - The limits of the registry, where a missing one takes its default.
 * @param writerThreads - The number of threads that writers share. The default is 4.
 * @returns The engine.
 * @internal
 */
export async function createStorageEngine(
  bindingPath: string | undefined,
  limits: StorageLimits | undefined,
  writerThreads = DEFAULT_WRITER_THREADS,
): Promise<StorageEngine> {
  const resolved = resolveStorageLimits(limits)
  return new RegistryStorage(await loadNativePages(bindingPath), resolved, writerThreads)
}
