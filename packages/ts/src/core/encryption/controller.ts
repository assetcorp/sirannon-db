import { shrinkColumnVersions } from '../compaction/column-versions.js'
import { asCompactionError, CompactionError } from '../compaction/errors.js'
import type { CompactionResult } from '../compaction/types.js'
import type { SQLiteConnection } from '../driver/types.js'
import { ReadOnlyError, SirannonError } from '../errors.js'
import type { FileReplacement } from '../file-replacement.js'
import type { PageCompaction, RegisteredReplicationEngines } from '../replication-engines.js'
import { StorageError } from '../storage/errors.js'
import { EncryptionError } from './errors.js'
import type { EncryptionKeySource } from './key.js'
import { type KeyChangeProgress, type KeyChangeReopenFailure, KeyChangeRun } from './key-change-job.js'
import { readKeyMetadata, type StoredKeyMetadata } from './key-metadata.js'
import { type StoredKeyChangeDeps, StoredKeyChangeRun } from './stored-key-change.js'
import type { EncryptionChange, EncryptionChangeStatus, EncryptionStatus } from './types.js'

/**
 * What the encryption controller needs beyond the parts that a key change works through.
 *
 * @internal
 */
export interface EncryptionControllerDeps extends StoredKeyChangeDeps {
  databaseId: string
  readOnly: boolean
  replicationEngines: RegisteredReplicationEngines
  onKeyChanged?: (key: EncryptionKeySource | null) => void
  /** Returns the error that stops the replacement of the file at this time, or `null` when it can start. */
  replacementRefusal: () => SirannonError | null
}

interface CipherDescription {
  cipher?: 'aegis-256' | 'sqlcipher-4'
  cipherVersion?: string
}

interface FileDescription extends StoredKeyMetadata, CipherDescription {}

const AEGIS_CIPHER_NAME = 'aegis'
const AEGIS_256_ALGORITHM_NAME = 'aegis-256'

function changeInProgress(): EncryptionError {
  return new EncryptionError(
    'A key change is already running on this database; wait for it to end before you start another',
    'ENCRYPTION_CHANGE_IN_PROGRESS',
  )
}

function engineDuringChange(): EncryptionError {
  return new EncryptionError(
    'A key change is replacing the file of this database, so a replication engine would stay on the replaced file; start the engine once the change ends',
    'ENCRYPTION_CHANGE_IN_PROGRESS',
  )
}

function compactionInProgress(): CompactionError {
  return new CompactionError(
    'A compaction is running on this database; wait for it to end before you compact the database or change its key',
    'COMPACTION_IN_PROGRESS',
  )
}

function engineDuringCompaction(): CompactionError {
  return new CompactionError(
    'A compaction is replacing the file of this database, so a replication engine would stay on the replaced file; start the engine once the compaction ends',
    'COMPACTION_IN_PROGRESS',
  )
}

function inProgress(replacement: FileReplacement | null): SirannonError {
  return replacement === 'compaction' ? compactionInProgress() : changeInProgress()
}

function describeReopenFailure(err: unknown): { code: string; message: string } {
  if (err instanceof SirannonError) return { code: err.code, message: err.message }
  return {
    code: 'DATABASE_OPEN_FAILED',
    message:
      'The database could not open its connections again after the key change put the new file in place; close it and open it with the new key',
  }
}

function invalidChange(): EncryptionError {
  return new EncryptionError(
    'changeEncryption takes { key }, where key is a function that returns 32 key bytes, or null to remove encryption',
    'INVALID_ENCRYPTION_KEY',
  )
}

async function readText(conn: SQLiteConnection, sql: string): Promise<string | undefined> {
  const row = (await (await conn.prepare(sql)).get()) as Record<string, unknown> | undefined
  const value = row === undefined ? undefined : Object.values(row)[0]
  return typeof value === 'string' && value.length > 0 ? value : undefined
}

async function readCipher(conn: SQLiteConnection): Promise<CipherDescription> {
  const hasEngineVersion = await readText(
    conn,
    "SELECT 'present' FROM pragma_function_list WHERE name = 'sqlite3mc_version'",
  )
  if (hasEngineVersion === undefined) {
    const sqlcipherVersion = await readText(conn, 'PRAGMA cipher_version')
    return sqlcipherVersion === undefined ? {} : { cipher: 'sqlcipher-4', cipherVersion: sqlcipherVersion }
  }
  const engineVersion = await readText(conn, 'SELECT sqlite3mc_version()')
  const cipher = await readText(conn, 'PRAGMA cipher')
  const algorithm = await readText(conn, 'PRAGMA algorithm')
  return {
    ...(cipher === AEGIS_CIPHER_NAME && algorithm === AEGIS_256_ALGORITHM_NAME ? { cipher: 'aegis-256' as const } : {}),
    ...(engineVersion === undefined ? {} : { cipherVersion: engineVersion }),
  }
}

/**
 * Reports how a database is encrypted, and runs one key change or compaction at a time.
 *
 * @internal
 */
export class DatabaseEncryptionController {
  private change: EncryptionChangeStatus = { state: 'idle' }
  private running: Promise<void> | null = null
  private runningReplacement: FileReplacement | null = null
  private storedRun: StoredKeyChangeRun | null = null
  private closing = false
  private described: FileDescription | null = null

  constructor(private readonly deps: EncryptionControllerDeps) {}

  /** `true` while the database file opens under a key. */
  get encrypted(): boolean {
    return this.deps.keyring.encrypted
  }

  /**
   * Returns whether the file is encrypted, the scheme that it is encrypted under, the engine's version, the stored
   * key identifier and change time, and the current or last key change.
   *
   * @returns The status.
   */
  async status(): Promise<EncryptionStatus> {
    const encrypted = this.deps.keyring.encrypted
    if (this.described === null && !this.deps.pool.suspended) this.described = await this.describeFile(encrypted)
    const described = this.described ?? {}
    return {
      encrypted,
      ...(encrypted && described.cipher !== undefined ? { cipher: described.cipher } : {}),
      ...(encrypted && described.cipherVersion !== undefined ? { cipherVersion: described.cipherVersion } : {}),
      ...(encrypted && described.keyId !== undefined ? { keyId: described.keyId } : {}),
      ...(described.changedAt === undefined ? {} : { changedAt: described.changedAt }),
      change: { ...this.change },
    }
  }

  /**
   * Encrypts the database, changes its key, or removes encryption, and resolves once the change ends.
   *
   * @param change - The target key function, or `null` for a plaintext file.
   * @returns The status after the change.
   * @throws `READ_ONLY` on a read-only database, `ENCRYPTION_CHANGE_IN_PROGRESS` while another change runs,
   * `COMPACTION_IN_PROGRESS` while a compaction runs, `REPLICATION_ACTIVE` while a replication engine writes to the
   * database, and the error that stopped the change.
   */
  async changeKey(change: EncryptionChange): Promise<EncryptionStatus> {
    if (this.deps.readOnly) throw new ReadOnlyError(this.deps.databaseId)
    const target = this.targetOf(change)
    if (this.running !== null) throw inProgress(this.runningReplacement)
    if (!this.deps.driver.capabilities.encryption) {
      throw new EncryptionError(
        'The driver that this Sirannon uses cannot encrypt a database, so it cannot change its key',
        'ENCRYPTION_UNSUPPORTED',
      )
    }
    const refusal = this.deps.replacementRefusal()
    if (refusal !== null) throw refusal
    const { end: endReplacement } = this.deps.replicationEngines.beginReplacement('key change', engineDuringChange)
    let status: EncryptionStatus
    try {
      status = await this.runChange(target)
    } finally {
      endReplacement()
    }
    if (this.deps.storage.isStored && status.change.reopenError === undefined) await this.uploadUnderNewKey()
    return status
  }

  private async uploadUnderNewKey(): Promise<void> {
    try {
      await this.deps.storage.requireStored().upload()
    } catch (err) {
      const reason = err instanceof Error ? err.message : String(err)
      throw new StorageError(
        `The database is under its new key on this node, but the object store holds it under the earlier key, so keep both keys until uploadToStorage succeeds: ${reason}`,
        'STORAGE_UNAVAILABLE',
        err,
      )
    }
  }

  private createRun(
    target: EncryptionKeySource | null,
    progress: KeyChangeProgress,
    replacement: FileReplacement,
    pages?: PageCompaction,
  ): KeyChangeRun | StoredKeyChangeRun {
    if (!this.deps.storage.isStored) return new KeyChangeRun(this.deps, target, progress, replacement, pages)
    if (pages !== undefined) {
      throw new CompactionError(
        'A replication group in object storage mode cannot compact its database',
        'COMPACTION_UNSUPPORTED',
      )
    }
    this.storedRun = new StoredKeyChangeRun(this.deps, target, progress, replacement)
    return this.storedRun
  }

  private async runChange(target: EncryptionKeySource | null): Promise<EncryptionStatus> {
    const isClosing = () => this.closing
    const progress: KeyChangeProgress = {
      update: (fields: Partial<EncryptionChangeStatus>) => {
        this.change = { ...this.change, ...fields }
      },
      get cancelled() {
        return isClosing()
      },
    }
    const run = this.createRun(target, progress, 'key change')
    this.change = { state: 'copying', target: target === null ? 'plaintext' : 'encrypted', startedAt: Date.now() }
    const outcome = run.run().then(
      reopenFailure => this.finished(target, reopenFailure),
      (err: unknown) => this.failed(err),
    )
    this.running = outcome.then(() => undefined)
    this.runningReplacement = 'key change'
    try {
      const failure = await outcome
      if (failure !== null) throw failure
    } finally {
      this.storedRun = null
      this.running = null
      this.runningReplacement = null
    }
    return this.status()
  }

  /**
   * Shrinks the column versions, and replaces the database file with a copy that leaves
   * out the file's free pages and keeps every rowid, under the database's current key. Resolves once the replacement
   * ends.
   *
   * @returns The size of the database before the copy and after the replacement.
   * @throws `READ_ONLY` on a read-only database, `COMPACTION_IN_PROGRESS` while a compaction runs,
   * `ENCRYPTION_CHANGE_IN_PROGRESS` during a key change, `REPLICATION_ACTIVE` on a live replica or a live primary
   * below feature level 6, `COMPACTION_UNSUPPORTED` when the database or its driver cannot replace the file,
   * `COMPACTION_ABORTED` when the compaction stops before the replacement, and the failure that follows the
   * replacement, which leaves the new file in place.
   */
  async compact(): Promise<CompactionResult> {
    if (this.deps.readOnly) throw new ReadOnlyError(this.deps.databaseId)
    if (this.running !== null) throw inProgress(this.runningReplacement)
    const refusal = this.deps.replacementRefusal()
    if (refusal !== null) throw refusal
    const { end: endReplacement, pages } = this.deps.replicationEngines.beginReplacement(
      'compaction',
      engineDuringCompaction,
    )
    try {
      const run = this.compactionRun(pages)
      const outcome = this.runCompaction(run, pages).catch((err: unknown) => Promise.reject(asCompactionError(err)))
      this.running = outcome.then(
        () => undefined,
        () => undefined,
      )
      this.runningReplacement = 'compaction'
      try {
        const failure = await outcome
        if (failure !== null) throw failure.cause
      } finally {
        this.storedRun = null
        this.running = null
        this.runningReplacement = null
      }
      return { bytesBefore: run.bytesBefore, bytesAfter: run.bytesAfter }
    } finally {
      endReplacement()
    }
  }

  private async runCompaction(
    run: KeyChangeRun | StoredKeyChangeRun,
    pages?: PageCompaction,
  ): Promise<KeyChangeReopenFailure | null> {
    const { pool, writerLock, replicationEngines } = this.deps
    try {
      const { writes } = replicationEngines
      await shrinkColumnVersions({
        pool,
        writerLock,
        maintenance: writes?.maintenance,
        keepsRowVersions: writes?.changeLog.keepsRowVersions() ?? true,
        closing: () => this.closing,
      })
    } catch (err) {
      pages?.cancel()
      if (err instanceof SirannonError) throw err
      throw new CompactionError('The compaction stopped, and the file keeps its size', 'COMPACTION_ABORTED', err)
    }
    return run.run()
  }

  private compactionRun(pages?: PageCompaction): KeyChangeRun | StoredKeyChangeRun {
    const isClosing = () => this.closing
    const progress: KeyChangeProgress = {
      update: () => undefined,
      get cancelled() {
        return isClosing()
      },
    }
    try {
      return this.createRun(this.deps.keyring.keySource, progress, 'compaction', pages)
    } catch (err) {
      throw asCompactionError(err)
    }
  }

  /** Whether a key change or a compaction is under way. */
  get replacing(): boolean {
    return this.running !== null
  }

  async waitForReplacement() {
    await this.running
  }

  /** Stops a running key change or compaction at its next step, and waits for it to leave the database as it was. */
  async cancel(): Promise<void> {
    this.closing = true
    this.storedRun?.interrupt()
    await this.running
  }

  private targetOf(change: EncryptionChange): EncryptionKeySource | null {
    if (typeof change !== 'object' || change === null || !('key' in change)) throw invalidChange()
    if (change.key === null) return null
    if (typeof change.key !== 'function') throw invalidChange()
    return change.key
  }

  private finished(target: EncryptionKeySource | null, reopenFailure: KeyChangeReopenFailure | null): null {
    this.change = {
      ...this.change,
      state: 'done',
      finishedAt: Date.now(),
      ...(reopenFailure === null ? {} : { reopenError: describeReopenFailure(reopenFailure.cause) }),
    }
    this.described = null
    this.deps.onKeyChanged?.(target)
    return null
  }

  private failed(err: unknown): unknown {
    const code = err instanceof SirannonError ? err.code : 'ENCRYPTION_CHANGE_ABORTED'
    const message = err instanceof Error ? err.message : 'The key change stopped'
    this.change = { ...this.change, state: 'failed', finishedAt: Date.now(), error: { code, message } }
    return err
  }

  private async describeFile(encrypted: boolean): Promise<FileDescription> {
    const { pool, writerLock } = this.deps
    const read = async (conn: SQLiteConnection): Promise<FileDescription> => {
      const metadata = await readKeyMetadata(conn)
      return { ...metadata, ...(encrypted ? await readCipher(conn) : {}) }
    }
    if (pool.readerCount > 0) return pool.withReader(read)
    return writerLock.run(() => read(pool.acquireReader()))
  }
}
