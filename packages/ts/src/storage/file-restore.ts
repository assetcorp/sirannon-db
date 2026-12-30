import { setTimeout as delay } from 'node:timers/promises'
import type { SQLiteDriver } from '../core/driver/types.js'
import { SirannonError } from '../core/errors.js'
import { StorageError } from '../core/storage/errors.js'
import type { ResolvedStorage } from '../core/storage/options.js'
import type { StoredRestore } from '../core/storage/restore.js'
import { readCommitPosition } from './commit-source.js'
import { type PieceHold, pageDigest, type RootProof } from './format.js'
import type { HostedDatabase } from './hosted-driver.js'
import { readLocalState } from './local-state.js'
import { NATIVE_OPEN, type NativeLayer } from './native-pages.js'
import { PageCopy } from './page-copy.js'
import { PieceCollector } from './piece-collector.js'
import { PieceTaken } from './piece-writer.js'
import { finishReplacement, removeSideFiles, replacementPath, withdrawReplacement } from './replacement-files.js'
import { ReplacementUploads } from './replacement-uploads.js'
import { claimRestore, deleteRestoredPieces, type RestoreClaim } from './restore-claim.js'
import type { SharedStorage } from './shared-storage.js'
import { SideFile } from './side-file.js'
import type { StoreClient } from './store-client.js'
import { sizeOf } from './stored-paths.js'
import { Uploader, type UploadSource } from './uploader.js'
import { ThreadSet } from './worker-threads.js'

const LARGEST_PAGE_BYTES = 65_536
const SMALLEST_PAGE_BYTES = 512
const PAGE_SIZE_OFFSET = 16
const PAGE_SIZE_FOR_65536 = 1
const MOST_FAILED_UPLOADS = 8
const UPLOAD_TRIES = 4
const FIRST_RETRY_DELAY_MS = 500

/**
 * What {@link FileRestore} needs from the engine that starts it.
 *
 * @internal
 */
export interface FileRestoreParts extends Pick<HostedDatabase, 'base' | 'startHost' | 'path' | 'encryptionKey'> {
  layer: NativeLayer
  client: StoreClient
  proof: RootProof
  /** Identifies the restore in every piece that it stores. */
  writerId: string
  shared: SharedStorage
  options: ResolvedStorage
  /** The length of the full copy that the restore starts from. */
  copyBytes: number
  /** Whether the restore can replace a database that the store holds under the same name. */
  replacesExisting: boolean
  /** Called once the restore ends. */
  onEnded: () => void
}

interface OpenCopy {
  file: SideFile
  copy: PageCopy
}

function brokenCopy(message: string): SirannonError {
  return new SirannonError(message, 'BACKUP_CHAIN_BROKEN')
}

function pageSizeOf(head: Buffer, copyBytes: number): number {
  const recorded = head.length > PAGE_SIZE_OFFSET + 1 ? head.readUInt16BE(PAGE_SIZE_OFFSET) : 0
  const pageSize = recorded === PAGE_SIZE_FOR_65536 ? LARGEST_PAGE_BYTES : recorded
  const isPower = (pageSize & (pageSize - 1)) === 0
  if (pageSize < SMALLEST_PAGE_BYTES || !isPower || copyBytes % pageSize !== 0) {
    throw brokenCopy(`The full copy has ${copyBytes} bytes and a page size of ${pageSize}, so it is no SQLite database`)
  }
  return pageSize
}

async function writersOfUndecidedRestore(path: string): Promise<string[] | null> {
  const replacement = replacementPath(path)
  const local = await readLocalState(replacement).catch(() => null)
  if (local?.phase !== 'entering' || (await sizeOf(replacement)) === null) return null
  const replaced = await readLocalState(path).catch(() => null)
  return replaced?.databaseId === local.databaseId ? null : local.writers.map(({ id }) => id)
}

/**
 * Builds a database from its backups in the object store, while the disk holds only the pages in use. An earlier
 * database at the same path and under the same name stays complete until the last step.
 *
 * @internal
 */
export class FileRestore implements StoredRestore {
  readonly path: string
  private readonly head: Buffer
  private headBytes = 0
  private opened: OpenCopy | null = null
  private uploader: Uploader | null = null
  private uploads: ReplacementUploads | null = null
  private keepsFiles = false
  private keepsPieces = false

  private constructor(
    private readonly parts: FileRestoreParts,
    private readonly claim: RestoreClaim,
  ) {
    this.path = replacementPath(parts.path)
    this.head = Buffer.alloc(Math.min(LARGEST_PAGE_BYTES, parts.copyBytes))
  }

  /**
   * Stores the first piece of the restore, and deletes what an earlier one leaves on disk.
   *
   * @param parts - The path, the store, and the settings.
   * @returns The restore.
   */
  static async start(parts: FileRestoreParts): Promise<FileRestore> {
    const { client, proof, writerId, shared, replacesExisting } = parts
    const path = replacementPath(parts.path)
    const undecidedWriters = await writersOfUndecidedRestore(parts.path)
    if (undecidedWriters === null) await finishReplacement(parts.path, async () => undefined)
    const claim = await claimRestore({
      ...{ path, client, cache: shared.blocks, proof, writerId, replacesExisting },
      undecidedWriters: undecidedWriters ?? [],
    })
    await withdrawReplacement(path)
    await removeSideFiles(path)
    return new FileRestore(parts, claim)
  }

  get driver(): SQLiteDriver {
    return this.requireOpened().file.driver
  }

  private requireOpened(): OpenCopy {
    if (this.opened === null) throw brokenCopy('The full copy is shorter than its first page')
    return this.opened
  }

  async addToCopy(bytes: Uint8Array): Promise<void> {
    try {
      const taken = bytes.subarray(0, this.head.length - this.headBytes)
      if (taken.length > 0) {
        this.head.set(taken, this.headBytes)
        this.headBytes += taken.length
        if (this.headBytes < this.head.length) return
        this.opened = await this.open()
        await this.opened.copy.add(this.head)
      }
      if (taken.length < bytes.length) await this.requireOpened().copy.add(bytes.subarray(taken.length))
    } catch (err) {
      throw this.explained(err)
    }
  }

  private explained(err: unknown): unknown {
    if (!(err instanceof PieceTaken)) return err
    return new StorageError(
      `Another node writes to '${this.parts.client.name}' during the restore, so the restore ends`,
      'STORAGE_CONFLICT',
      err,
    )
  }

  private async open(): Promise<OpenCopy> {
    const { layer, client, writerId, shared, options, copyBytes, encryptionKey } = this.parts
    const { state } = this.claim
    const pageSize = pageSizeOf(this.head, copyBytes)
    const pages = copyBytes / pageSize
    const file = await SideFile.open({
      ...this.parts,
      Native: layer.Native,
      path: this.path,
      mode: NATIVE_OPEN.root,
      pageSize,
      pages,
      threads: new ThreadSet(1),
      index: () => state.index,
      cacheBytes: () => options.cacheBytes,
    })
    try {
      const firstPage = this.head.subarray(0, pageSize)
      await file.native.install(Uint32Array.of(1), firstPage, pageDigest(1, firstPage), true, 0n)
      const key = await encryptionKey?.()
      if (key !== undefined) {
        try {
          layer.bindPageKey(this.path, key)
        } finally {
          key.fill(0)
        }
      }
    } catch (err) {
      await file.close().catch(() => undefined)
      throw err
    }
    const { native } = file
    const copy = new PageCopy({ client, cache: shared.blocks, native, state, writerId, pageSize, pages })
    return { file, copy }
  }

  async finishCopy(): Promise<void> {
    const { file, copy } = this.requireOpened()
    try {
      await copy.finish()
    } catch (err) {
      throw this.explained(err)
    }
    const { client, writerId, shared, options } = this.parts
    const { native, fetcher } = file
    this.uploader = new Uploader(client, native, this.claim.state, shared.blocks, fetcher, writerId)
    const authorize = async () => undefined
    this.uploads = new ReplacementUploads(file, this.uploader, shared, options, authorize, MOST_FAILED_UPLOADS)
  }

  get failure(): StorageError | null {
    return this.uploads?.failure ?? null
  }

  async publish(): Promise<void> {
    const { file } = this.requireOpened()
    const { state, newestTerm, holds } = this.claim
    const source = await this.lastCommit(file)
    await this.uploads?.stop()
    if (this.failure !== null) throw this.failure
    while (file.native.status().pending > 0) await this.upload(file, source, [])
    this.keepsFiles = true
    this.keepsPieces = true
    try {
      await state.publish(this.parts.writerId, newestTerm + 1n, holds)
    } catch (err) {
      await withdrawReplacement(this.path)
      this.keepsFiles = false
      this.keepsPieces = false
      throw err
    }
    try {
      await this.upload(file, source, holds)
    } catch (err) {
      if (!state.root.complete) throw await this.failureOfRoot(err)
    }
    const done = async () => undefined
    await new PieceCollector(this.parts.client, () => ({ pinned: [] }), done).collect(state)
    await file.trimCache()
    await file.close()
    await finishReplacement(this.parts.path, async () => undefined)
    this.parts.onEnded()
  }

  private async failureOfRoot(err: unknown): Promise<unknown> {
    if (err instanceof StorageError && err.code === 'STORAGE_CONFLICT') {
      await withdrawReplacement(this.path)
      this.keepsFiles = false
      return err
    }
    const { client, path } = this.parts
    return new StorageError(
      `The restore of '${client.name}' fails while it stores its last piece, so its result is undecided. Restore again with the same options, or open the database at ${path} with the storage option, to finish it`,
      'STORAGE_UNAVAILABLE',
      err,
    )
  }

  private async lastCommit(file: SideFile): Promise<UploadSource> {
    const conn = await file.driver.open(this.path, { walMode: false, walAutoCheckpoint: 0 })
    try {
      const position = await readCommitPosition(conn)
      const release = async () => undefined
      return { authorize: release, fixCommit: async () => ({ ...position, release }) }
    } finally {
      await conn.close()
    }
  }

  private async upload(file: SideFile, source: UploadSource, holds: readonly PieceHold[]): Promise<void> {
    const { uploader } = this
    if (uploader === null) return
    const { pending, pageSize } = file.native.status()
    for (let attempt = 1; ; attempt++) {
      try {
        await this.parts.shared.withUploadMemory(pending * pageSize, () => uploader.upload(source, holds))
        return
      } catch (err) {
        const isOutage = err instanceof StorageError && err.code === 'STORAGE_UNAVAILABLE'
        if (!isOutage || attempt === UPLOAD_TRIES) throw this.explained(err)
        await delay(FIRST_RETRY_DELAY_MS * 2 ** attempt)
      }
    }
  }

  async discard(): Promise<void> {
    const { opened } = this
    try {
      this.interrupt()
      await opened?.copy.abandon()
      await this.uploads?.stop()
      await opened?.file.close().catch(() => undefined)
      if (!this.keepsFiles) await removeSideFiles(this.path)
      if (this.keepsPieces) return
      const { client, writerId } = this.parts
      await deleteRestoredPieces(client, writerId, this.claim.firstPiece).catch(() => undefined)
    } finally {
      this.parts.onEnded()
    }
  }

  /** Ends the statements that wait for the object store, because the restore stops or the process ends. */
  interrupt(): void {
    this.opened?.file.abandon()
  }
}
