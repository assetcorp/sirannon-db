import { randomBytes } from 'node:crypto'
import { dirname, resolve } from 'node:path'
import type { SQLiteDriver } from '../core/driver/types.js'
import type { StorageEngine, StorageReader, StoredDatabase, StoredDatabaseRequest } from '../core/storage/engine.js'
import { StorageError } from '../core/storage/errors.js'
import type { GroupCopy, GroupEntry, GroupRoot } from '../core/storage/group.js'
import {
  type ResolvedStorage,
  type ResolvedStorageLimits,
  resolveStorageLimits,
  resolveStorageOptions,
} from '../core/storage/options.js'
import type { StoredRestore, StoredRestoreRequest } from '../core/storage/restore.js'
import type { StorageLimits } from '../core/storage/types.js'
import { ClosedCaches } from './closed-caches.js'
import { FileRestore } from './file-restore.js'
import { rootProof } from './format.js'
import { holdsStoredFiles, isOutOfStore, prepareGroupEntry } from './group-entry.js'
import { hostedDriver } from './hosted-driver.js'
import { loadNativeLayer, type NativeLayer } from './native-pages.js'
import { type EntryRequest, openStoredFiles, prepareEntry } from './open-stored.js'
import { hasReplacement } from './replacement-files.js'
import { RootCopy } from './root-copy.js'
import { SharedStorage } from './shared-storage.js'
import { StoreClient } from './store-client.js'
import { StoredFile } from './stored-database.js'
import { StoredReader } from './stored-reader.js'

const KEPT_SHARE = 0.9
const PARALLEL_CLOSES = 16
const DEFAULT_WRITER_THREADS = 4
const WRITER_ID_BYTES = 16

type EngineRequest = Omit<StoredDatabaseRequest, 'moveStoreCopy'>

type Checked<Request extends EngineRequest> = Omit<Request, 'options'> & {
  options: ResolvedStorage
  startHost: NonNullable<SQLiteDriver['startWriterHost']>
}

class RegistryStorage implements StorageEngine {
  private readonly shared: SharedStorage
  private readonly databases = new Map<string, StoredFile>()
  private readonly readers = new Map<string, StoredReader>()
  private readonly sideFiles = new Set<{ interrupt(): void }>()
  private readonly closedCaches: ClosedCaches
  private readonly turns = new Map<string, Promise<void>>()
  private trimming = false
  private ended = false

  constructor(
    private readonly layer: NativeLayer,
    limits: ResolvedStorageLimits,
    writerThreads: number,
  ) {
    this.shared = new SharedStorage(limits, writerThreads, () => this.trimToLimit())
    this.closedCaches = new ClosedCaches(layer.Native, path => this.databases.has(path) || this.readers.has(path))
    process.on('exit', this.abandonAll)
  }

  private readonly abandonAll = (): void => {
    for (const database of [...this.databases.values(), ...this.readers.values()]) database.abandon()
    for (const file of this.sideFiles) file.interrupt()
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

  private check<Request extends EngineRequest>(request: Request): Checked<Request> {
    const options = resolveStorageOptions(request.id, request.options)
    const startHost = request.driver.startWriterHost
    if (startHost === undefined) {
      throw new StorageError(
        'Object storage mode needs a driver that opens connections on worker threads',
        'STORAGE_UNSUPPORTED',
      )
    }
    if (this.ended) throw new StorageError('The registry is closed', 'STORAGE_CONFLICT')
    return { ...request, path: resolve(request.path), options, startHost }
  }

  async open(request: StoredDatabaseRequest): Promise<StoredDatabase> {
    const checked = this.check(request)
    return this.inTurn(checked.path, () => this.openInTurn(checked))
  }

  async prepareMove(request: StoredDatabaseRequest, group?: GroupEntry): Promise<void> {
    const checked = this.check(request)
    await this.inTurn(checked.path, async () => {
      if (await hasReplacement(checked.path)) {
        throw new StorageError(
          `A restore into the object store is unfinished at ${checked.path}, so close the database and open it with the storage option to finish the restore`,
          'STORAGE_CONFLICT',
        )
      }
      const entry = await this.entryRequest(checked)
      await (group === undefined ? prepareEntry(entry) : prepareGroupEntry(entry, group))
    })
  }

  async openRootCopy(request: StoredDatabaseRequest, root: GroupRoot): Promise<GroupCopy> {
    const checked = this.check(request)
    const { driver: base, startHost, path, encryptionKey, options, moveStoreCopy } = checked
    const copy: RootCopy = await RootCopy.open(
      {
        ...(await this.entryRequest(checked)),
        ...{ base, startHost, encryptionKey, options, moveStoreCopy },
        Native: this.layer.Native,
        shared: this.shared,
        replaceClosedFiles: replace =>
          this.inTurn(path, async () => {
            const held = this.databases.get(path)
            await (held === undefined ? replace() : held.replaceClosedFiles(replace))
          }),
        onEnded: () => this.sideFiles.delete(copy),
      },
      root,
    )
    this.sideFiles.add(copy)
    return copy
  }

  holdsStoredFiles(databasePath: string): Promise<boolean> {
    const path = resolve(databasePath)
    return this.inTurn(path, () => holdsStoredFiles(path, this.layer.Native))
  }

  isOutOfStore(request: StoredDatabaseRequest): Promise<boolean> {
    const { path, options } = this.check(request)
    return this.inTurn(path, () => isOutOfStore(path, options.name, this.layer.Native))
  }

  private async entryRequest({ path, options, encryptionKey }: Checked<EngineRequest>): Promise<EntryRequest> {
    const key = encryptionKey === undefined ? null : await encryptionKey()
    const proof = rootProof(key)
    key?.fill(0)
    return {
      path,
      client: new StoreClient(options.store, options.name, options.requestTimeoutMs, this.shared.limiter),
      proof,
      writerId: randomBytes(WRITER_ID_BYTES).toString('hex'),
    }
  }

  async openReader(request: StoredDatabaseRequest): Promise<StorageReader> {
    const checked = this.check(request)
    const { driver: base, startHost, path, encryptionKey, options } = checked
    return this.inTurn(path, async () => {
      await this.assertClosed(path)?.release()
      const { shared } = this
      const reader = new StoredReader({
        ...{ base, startHost, path, encryptionKey, options, shared },
        Native: this.layer.Native,
        client: new StoreClient(options.store, options.name, options.requestTimeoutMs, shared.limiter),
        onClosed: () => this.readers.delete(path),
      })
      await reader.prepare()
      this.readers.set(path, reader)
      return reader
    })
  }

  private assertClosed(path: string): StoredFile | undefined {
    const held = this.databases.get(path)
    if (!held?.isOpen && !this.readers.has(path)) return held
    throw new StorageError(`This registry has the database at ${path} open`, 'STORAGE_CONFLICT')
  }

  releaseFiles(databasePath: string): Promise<void> {
    const path = resolve(databasePath)
    return this.inTurn(path, async () => {
      await this.assertClosed(path)?.release()
    })
  }

  async startRestore(request: StoredRestoreRequest): Promise<StoredRestore> {
    const checked = this.check(request)
    return this.inTurn(checked.path, async () => {
      await this.assertClosed(checked.path)?.release()
      const { driver: base, startHost, path, encryptionKey, options, copyBytes, replacesExisting } = checked
      const restore: FileRestore = await FileRestore.start({
        ...(await this.entryRequest(checked)),
        layer: this.layer,
        shared: this.shared,
        ...{ base, startHost, path, encryptionKey, options, copyBytes, replacesExisting },
        onEnded: () => this.sideFiles.delete(restore),
      })
      this.sideFiles.add(restore)
      return restore
    })
  }

  private async openInTurn(request: Checked<StoredDatabaseRequest>): Promise<StoredDatabase> {
    const { path, options, startHost } = request
    const held = this.assertClosed(path)
    if (held?.released) await held.released.catch(() => undefined)
    const database = this.databases.get(path) ?? (await this.openFiles(request))
    const driver = hostedDriver({
      base: request.driver,
      startHost,
      path,
      readers: this.shared.readers,
      writers: this.shared.writers,
      encryptionKey: request.encryptionKey,
      lastFailure: database.lastFetchFailure,
    })
    const { driver: base, encryptionKey, moveStoreCopy, waitsForGroup = false } = request
    database.open(driver, { base, startHost, encryptionKey, moveStoreCopy, options, waitsForGroup })
    return database
  }

  private async openFiles(request: Checked<StoredDatabaseRequest>): Promise<StoredFile> {
    const { shared } = this
    const { Native } = this.layer
    const { id, path, options, startHost, encryptionKey, moveStoreCopy } = request
    this.closedCaches.scan(dirname(path)).then(
      () => this.trimToLimit(),
      () => undefined,
    )
    const entry = await this.entryRequest(request)
    let serve = (): void => {}
    const files = await openStoredFiles({
      ...entry,
      cache: shared.blocks,
      Native,
      wake: () => serve(),
      moveStoreCopy,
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
      client: entry.client,
      writerId: entry.writerId,
      shared,
      options,
      Native,
      inTurn: operation => this.inTurn(path, operation),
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
      if (database instanceof StoredReader) await database.clearCache()
    }
  }

  clearCache(databasePath: string): Promise<number> {
    const path = resolve(databasePath)
    return this.inTurn(path, async () => {
      const reader = this.readers.get(path)
      if (reader !== undefined) return reader.clearCache()
      const held = this.databases.get(path)
      if (held?.released) await held.released.catch(() => undefined)
      return this.databases.get(path)?.clearCache() ?? this.closedCaches.clear(path)
    })
  }

  async close(): Promise<void> {
    if (this.ended) return
    this.ended = true
    await Promise.all(this.turns.values())
    await Promise.all([...this.readers.values()].map(reader => reader.close()))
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
  return new RegistryStorage(await loadNativeLayer(bindingPath), resolved, writerThreads)
}
