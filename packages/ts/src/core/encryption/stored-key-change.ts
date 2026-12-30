import { createMainSchemaTriggers, dropMainSchemaTriggers } from '../cdc/trigger-sql.js'
import type { DatabaseFileSystem } from '../driver/file-system.js'
import type { SQLiteConnection } from '../driver/types.js'
import { SirannonError } from '../errors.js'
import type { FileReplacement } from '../file-replacement.js'
import type { LoadedExtensions } from '../loaded-extensions.js'
import type { PageCompaction } from '../replication-engines.js'
import type { DatabaseStorageController } from '../storage/controller.js'
import type { StoredReplacement } from '../storage/replacement.js'
import { type EncryptionKeySource, resolveEncryptionKey, wipeEncryptionKey } from './key.js'
import { startKeyChangeCapture } from './key-change-capture.js'
import { assertDatabaseOpen, catchUpWithWrites } from './key-change-catch-up.js'
import {
  attachNewFile,
  attachOriginal,
  copyHeaderValues,
  copyUncapturedTables,
  detachNewFile,
  detachOriginal,
  exportFunctionMissing,
  exportSnapshot,
  readDatabaseBytes,
  readInteger,
  readSchemaVersion,
  selectExportFunction,
} from './key-change-copy.js'
import { removeKeyChangeFiles } from './key-change-files.js'
import type { KeyChangeDeps, KeyChangeProgress, KeyChangeReopenFailure } from './key-change-job.js'
import { type KeyChangeCapture, keyChangeAborted, requireKeyChangePart } from './key-change-round.js'
import { assertSchemaUnchanged, checkpointTruncate, reopenPool, requireFiles } from './key-change-steps.js'
import { copyLocalStoreUnderTargetKey } from './key-change-store.js'
import { writeKeyChange } from './key-metadata.js'
import { EncryptionKeyring } from './keyring.js'

const READ_CONNECTION_DRAIN_TIMEOUT_MS = 30_000

/**
 * What {@link StoredKeyChangeRun} needs from an open database in object storage mode.
 *
 * @internal
 */
export interface StoredKeyChangeDeps extends KeyChangeDeps {
  storage: DatabaseStorageController
  extensions: LoadedExtensions
  /** Starts the uploads of the database through its current connections. */
  attachStorage: () => void
}

/**
 * Changes the key of a database in object storage mode, or compacts it. The new file takes its pages from the object
 * store and uploads them there, so the local disk holds a limited number of the pages of either file. Reads and writes
 * proceed until the last round.
 *
 * @internal
 */
export class StoredKeyChangeRun {
  private readonly files: DatabaseFileSystem
  private readonly targetRing: EncryptionKeyring
  private stored: StoredReplacement | null = null
  private source: SQLiteConnection | null = null
  private targetConn: SQLiteConnection | null = null
  private capture: KeyChangeCapture | null = null
  private triggers: string[] = []
  private schemaVersion = 0n
  private rounds = 0
  /** The size of the database at the commit that the new file starts from. */
  bytesBefore = 0
  /** The size of the database after the replacement. */
  bytesAfter = 0

  /**
   * @param deps - The open database.
   * @param target - The key function of the target key, or `null` for a plaintext database.
   * @param progress - Receives the progress, and reports a close of the database.
   * @param replacement - `compaction` when the database keeps its key.
   * @param pages - Gives the compacted file to the replicas of a group while the primary keeps writing.
   */
  constructor(
    private readonly deps: StoredKeyChangeDeps,
    private readonly target: EncryptionKeySource | null,
    private readonly progress: KeyChangeProgress,
    private readonly replacement: FileReplacement,
    private readonly pages?: PageCompaction,
  ) {
    this.files = requireFiles(deps.driver, deps.path)
    this.targetRing = new EncryptionKeyring(target)
  }

  /**
   * Performs every step of the change.
   *
   * @returns `null` when every step succeeds, or the failure that follows the replacement of the file.
   * @throws A `StorageError` when the object store stops the change, an `EncryptionError` with
   * `ENCRYPTION_CHANGE_ABORTED` when another failure does, and the error of the target key function. The database is
   * unchanged after each of them.
   */
  async run(): Promise<KeyChangeReopenFailure | null> {
    const { pages } = this
    try {
      await pages?.verify()
      await this.copyDatabase()
      await this.openTarget()
      await pages?.stage(this.requireTarget(), () => this.requireStored().openTarget(true), true)
      await this.catchUp()
      await this.replaceWithBackupsPaused()
      await pages?.wait()
      return null
    } catch (err) {
      const cause = this.stored?.failure ?? err
      pages?.cancel()
      await this.release()
      if (this.isInstalled) return { cause }
      throw this.failureOf(cause)
    }
  }

  /** Ends the statements that wait for the object store, because the database closes. */
  interrupt(): void {
    this.stored?.interrupt()
  }

  private get isInstalled(): boolean {
    return this.stored?.isInstalled === true
  }

  private failureOf(cause: unknown): unknown {
    if (this.progress.cancelled) return keyChangeAborted('The database closes before the key change ends', cause)
    if (cause instanceof SirannonError) return cause
    return keyChangeAborted('The key change fails, and the database is unchanged', cause)
  }

  private requireStored(): StoredReplacement {
    return requireKeyChangePart(this.stored, 'The key change has no new file')
  }

  private requireCapture(): KeyChangeCapture {
    return requireKeyChangePart(this.capture, 'The key change has no record of the writes since the copy')
  }

  private requireTarget(): SQLiteConnection {
    return requireKeyChangePart(this.targetConn, 'The key change has no connection to the new file')
  }

  private readonly startCapture = async (writer: SQLiteConnection): Promise<void> => {
    await this.stopCapture()
    this.capture = await startKeyChangeCapture(writer)
    this.bytesBefore = await readDatabaseBytes(writer)
    this.schemaVersion = await readSchemaVersion(writer)
  }

  private async stopCapture(): Promise<void> {
    const { capture } = this
    this.capture = null
    await capture?.stop()
  }

  private async copyDatabase(): Promise<void> {
    const { storage, extensions, path } = this.deps
    await removeKeyChangeFiles(this.files, path)
    const stored = await storage.requireStored().startReplacement({
      ...(this.target === null ? {} : { encryptionKey: () => this.targetRing.freshKeyBytes() }),
      atCommit: this.startCapture,
    })
    this.stored = stored
    assertDatabaseOpen(this.progress)
    const source = await extensions.open(() => stored.openSource())
    this.source = source
    const exportFunction = await selectExportFunction(source)
    if (exportFunction === null) throw exportFunctionMissing()
    await this.createTarget(stored, source)
    stored.startUploads()
    const key = this.target === null ? undefined : await resolveEncryptionKey(this.target)
    try {
      await attachNewFile(source, stored.targetPath, key?.bytes)
    } finally {
      wipeEncryptionKey(key)
    }
    await source.exec('BEGIN')
    await exportSnapshot(source, exportFunction, this.pages?.exportBytesPerSecond)
    await copyHeaderValues(source)
    await source.exec('COMMIT')
    await detachNewFile(source)
    await this.closeSource()
    await stored.closeSource()
  }

  private async createTarget(stored: StoredReplacement, source: SQLiteConnection): Promise<void> {
    const pageSize = await readInteger(source, 'PRAGMA main.page_size')
    const autoVacuum = await readInteger(source, 'PRAGMA main.auto_vacuum')
    const created = await stored.openTarget()
    try {
      await created.exec(`PRAGMA page_size = ${pageSize}`)
      await created.exec(`PRAGMA auto_vacuum = ${autoVacuum}`)
      await created.exec('PRAGMA user_version = 1')
    } finally {
      await created.close()
    }
    await (await stored.openTarget()).close()
  }

  private async openTarget(): Promise<void> {
    const { storage, keyring } = this.deps
    const target = await this.requireStored().openTarget(this.pages !== undefined)
    this.targetConn = target
    await target.permitSchemaWrites?.()
    await target.exec('PRAGMA foreign_keys = OFF')
    this.triggers = await target.transaction(dropMainSchemaTriggers)
    const original = keyring.keySource
    const key = original === null ? undefined : await resolveEncryptionKey(original)
    try {
      await attachOriginal(target, storage.requireStored().path, key?.bytes)
    } finally {
      wipeEncryptionKey(key)
    }
  }

  private async catchUp(): Promise<void> {
    this.rounds += await catchUpWithWrites({
      ...this.deps,
      progress: this.progress,
      schemaVersion: this.schemaVersion,
      capture: this.requireCapture(),
      target: this.requireTarget(),
      afterRound: async () => this.pages?.catchUp(this.requireTarget()),
    })
  }

  private async endUploads(): Promise<void> {
    const stored = this.requireStored()
    if (!this.pages?.needsRoot) return stored.stopUploads()
    const target = this.requireTarget()
    await checkpointTruncate(target)
    await stored.uploadRest(target)
  }

  private async replaceWithBackupsPaused(): Promise<void> {
    const { backups } = this.deps
    const pausesCycle = await backups.pauseCycle()
    try {
      await backups.pauseCopies()
      await this.catchUp()
      this.progress.update({ state: 'swapping', rounds: this.rounds })
      await this.endUploads()
      if (pausesCycle) await backups.forgetPausedChain()
      await this.replaceFile()
    } finally {
      backups.resumeCopies()
      if (pausesCycle) await backups.resumeCycle({ newChain: false })
    }
  }

  private async replaceFile(): Promise<void> {
    const { storage, fileConnections, writerLock, pool, attachStorage } = this.deps
    await storage.whileReplacing(async () => {
      try {
        await storage.finish(true)
        await fileConnections.closeForReplacement(READ_CONNECTION_DRAIN_TIMEOUT_MS)
        assertDatabaseOpen(this.progress)
        await writerLock.run(async () => {
          try {
            await this.finishTarget()
            await this.closePool()
            await this.pages?.verify()
            await this.requireStored().install()
            await this.pages?.installed()
          } finally {
            await this.reopenDatabase()
          }
        })
      } finally {
        try {
          await fileConnections.reopenAfterReplacement()
        } finally {
          if (!pool.suspended) attachStorage()
        }
      }
    })
  }

  private async finishTarget(): Promise<void> {
    const target = this.requireTarget()
    const capture = this.requireCapture()
    const writer = this.deps.pool.acquireWriter()
    await assertSchemaUnchanged(writer, this.schemaVersion)
    const { pages } = this
    const last = await capture.drain(writer)
    if (!pages) await last.apply(target)
    this.rounds++
    this.progress.update({ rounds: this.rounds })
    await target.transaction(async conn => {
      if (pages) await last.apply(conn)
      await capture.finish(conn)
      await copyUncapturedTables(conn)
      await createMainSchemaTriggers(conn, this.triggers)
      await pages?.prepare(conn)
      if (this.replacement === 'key change') await writeKeyChange(conn, this.targetRing.keyId, Date.now())
    })
    await pages?.capture(target)
    await detachOriginal(target)
    if (pages) await checkpointTruncate(target)
    if (pages?.needsRoot) await pages.shareRoot(await this.requireStored().storeRoot(target))
    await this.closeTarget()
    await this.stopCapture()
  }

  private async closePool(): Promise<void> {
    const { pool, path, keyring, driver } = this.deps
    await pool.closeReaders(READ_CONNECTION_DRAIN_TIMEOUT_MS, this.replacement)
    if (this.replacement === 'key change') {
      await copyLocalStoreUnderTargetKey(driver, this.files, path, keyring, this.targetRing)
    }
    await pool.closeWriter()
  }

  private async reopenDatabase(): Promise<void> {
    const { pool, cdc, keyring, storage } = this.deps
    if (!pool.suspended) return
    await this.closeTarget()
    await this.requireStored().discard()
    if (this.isInstalled) keyring.replace(this.target)
    await pool.closeWriter()
    await storage.reopenFiles()
    await reopenPool(pool, cdc)
    if (this.isInstalled) this.bytesAfter = await readDatabaseBytes(pool.acquireWriter())
  }

  private async closeSource(): Promise<void> {
    const source = this.source
    this.source = null
    await source?.close()
  }

  private async closeTarget(): Promise<void> {
    const { targetConn } = this
    this.targetConn = null
    await targetConn?.close()
  }

  private async release(): Promise<void> {
    const { writerLock, path } = this.deps
    this.interrupt()
    await this.closeSource().catch(() => undefined)
    await this.closeTarget().catch(() => undefined)
    if (this.capture !== null) await writerLock.run(() => this.stopCapture()).catch(() => undefined)
    await this.stored?.discard().catch(() => undefined)
    if (!this.isInstalled) await removeKeyChangeFiles(this.files, path).catch(() => undefined)
  }
}
