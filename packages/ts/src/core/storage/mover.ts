import { checkpointLog } from '../backup/checkpoint.js'
import type { ConnectionPool } from '../connection-pool.js'
import type { DatabaseBackupController } from '../database-backup.js'
import type { DatabaseCdcController } from '../database-cdc.js'
import type { DatabaseEncryptionController } from '../encryption/controller.js'
import { EncryptionError } from '../encryption/errors.js'
import { reopenPool } from '../encryption/key-change-steps.js'
import { SirannonError } from '../errors.js'
import type { DatabaseFileConnections } from '../file-connections.js'
import type { RegisteredReplicationEngines } from '../replication-engines.js'
import type { WriterLock } from '../writer-lock.js'
import type { DatabaseStorageController } from './controller.js'
import { StorageError } from './errors.js'
import type { GroupEntry } from './group.js'
import type { StorageOptions, StorageStatus } from './types.js'

const READ_DRAIN_TIMEOUT_MS = 30_000
const RESUME_RETRY_MS = 60_000

/**
 * What {@link StorageMover} needs from the open database.
 *
 * @internal
 */
export interface StorageMoverDeps {
  databaseId: string
  storage: DatabaseStorageController
  encryption: DatabaseEncryptionController
  replicationEngines: RegisteredReplicationEngines
  pool: ConnectionPool
  writerLock: WriterLock
  fileConnections: DatabaseFileConnections
  cdc: DatabaseCdcController
  backups: DatabaseBackupController
  /** Starts the uploads of the database through its current connections. */
  attach: () => void
  /** Receives the options that the next open of the database needs. */
  onChanged?: (options: StorageOptions | null) => void
}

function moveInProgress(): StorageError {
  return new StorageError(
    'Another storage move of this database is under way, so wait for it to end',
    'STORAGE_CONFLICT',
  )
}

/**
 * Moves an open database into object storage mode and out of it. Reads and writes proceed during the requests to the
 * store, and wait only while the database closes its connections and opens them again.
 *
 * @internal
 */
export class StorageMover {
  private step: Promise<void> | null = null
  private moving = false
  private closing = false
  private retryTimer: ReturnType<typeof setTimeout> | null = null

  constructor(private readonly deps: StorageMoverDeps) {}

  /**
   * Returns the error for an operation that replaces the whole file while the database moves in or out of the mode.
   *
   * @returns The error, or `null` when the operation can start.
   */
  readonly replacementRefusal = (): SirannonError | null =>
    this.moving || this.deps.storage.status()?.state === 'leaving' ? moveInProgress() : null

  /**
   * Moves the database into the mode or out of it, or changes the limits of a database in the mode.
   *
   * @param options - The storage options, or `null` for an ordinary file on disk.
   * @returns The status in the mode, or `null` out of it.
   */
  async change(options: StorageOptions | null): Promise<StorageStatus | null> {
    const { storage } = this.deps
    if (this.moving) throw moveInProgress()
    if (options === null) {
      if (storage.isStored) await this.move(() => this.leave(false))
      else if (storage.awaitedOptions !== null) this.awaitGroup(null)
      return null
    }
    if (storage.isStored) {
      storage.change(options)
      this.deps.onChanged?.(options)
      const status = storage.status()
      return status?.state === 'entering' && !storage.isReplicated ? this.uploadEveryPage() : status
    }
    if (storage.waitsForGroup) {
      this.awaitGroup(options)
      return null
    }
    await this.move(() => this.enter(options))
    return this.uploadEveryPage()
  }

  private async uploadEveryPage(): Promise<StorageStatus> {
    const { storage } = this.deps
    await storage.requireStored().upload()
    const status = storage.status()
    if (this.closing) throw this.closedDuringMove()
    if (status?.state !== 'active') {
      throw new StorageError(
        `Database '${this.deps.databaseId}' starts another storage move before this one ends`,
        'STORAGE_CONFLICT',
      )
    }
    return status
  }

  private awaitGroup(options: StorageOptions | null): void {
    this.deps.storage.awaitGroup(options)
    this.deps.onChanged?.(options)
  }

  /**
   * Moves the ordinary file of a replication group into the store with the options that the database has for the move.
   *
   * @param entry - The root to start from, or the copy of this node. Omit it for a group without a coordinator.
   */
  async enterGroup(entry?: GroupEntry): Promise<void> {
    await this.earlierReplacement()
    const options = this.deps.storage.awaitedOptions
    if (options === null) return
    await this.move(() => this.enter(options, entry))
  }

  /** Finishes a move out of the store that a restart interrupts, and tries again after a failure. */
  resume(): void {
    if (this.closing || this.deps.storage.status()?.state !== 'leaving' || this.moving) return
    this.move(() => this.leave(true)).catch(() => {
      if (this.closing) return
      this.retryTimer = setTimeout(() => this.resume(), RESUME_RETRY_MS)
      this.retryTimer.unref?.()
    })
  }

  /** Stops a move before its next change to the files, and waits for the change under way. */
  async cancel(): Promise<void> {
    this.closing = true
    if (this.retryTimer !== null) clearTimeout(this.retryTimer)
    await this.step
  }

  private closedDuringMove(): SirannonError {
    return new SirannonError(
      `Database '${this.deps.databaseId}' closes before its storage move ends, and the next open resumes the move`,
      'DATABASE_CLOSED',
    )
  }

  private async move(operation: () => Promise<void>): Promise<void> {
    await this.earlierReplacement(() => this.moving)
    if (this.moving) throw moveInProgress()
    if (this.closing) throw this.closedDuringMove()
    const { end } = this.deps.replicationEngines.beginReplacement('storage move', moveInProgress)
    this.moving = true
    try {
      await this.asStep(operation)
    } finally {
      this.moving = false
      end()
    }
  }

  private async earlierReplacement(ends: () => boolean = () => false): Promise<void> {
    const { encryption } = this.deps
    while (!ends() && (encryption.replacing || this.step !== null)) {
      if (encryption.replacing) await encryption.waitForReplacement()
      else await this.step
    }
  }

  private async asStep(operation: () => Promise<void>): Promise<void> {
    const running = operation()
    this.step = running.catch(() => undefined)
    try {
      await running
    } finally {
      this.step = null
    }
  }

  /**
   * Installs the copy of the database that a replica receives from its primary, once any storage move ends.
   *
   * @param replacesFile - Whether the copy takes the place of the database file.
   * @param install - Installs the copy.
   */
  async installCopy(replacesFile: boolean, install: () => Promise<void>): Promise<void> {
    const { storage, encryption, attach } = this.deps
    if (storage.storeName === null && !this.moving) {
      await encryption.waitForReplacement()
      return install()
    }
    await this.earlierReplacement()
    if (this.closing) throw this.closedDuringMove()
    if (!replacesFile) return this.asStep(install)
    await this.asStep(() =>
      storage.whileReplacing(async () => {
        try {
          await storage.finish(true)
          await install()
        } finally {
          if (storage.isStored) attach()
        }
      }),
    )
  }

  private async enter(options: StorageOptions, group?: GroupEntry): Promise<void> {
    const { storage, attach, onChanged } = this.deps
    await storage.prepareMove(options, group)
    if (this.closing) throw this.closedDuringMove()
    await this.withBackupsPaused(async pausesCycle => {
      try {
        await this.withFileClosed(() => storage.install(options), pausesCycle)
      } finally {
        if (storage.isStored) attach()
      }
    })
    onChanged?.(options)
  }

  private async leave(resumed: boolean): Promise<void> {
    const { storage, backups, attach, onChanged } = this.deps
    try {
      await storage.requireStored().fetchEveryPage(() => this.closing)
      if (this.closing) throw this.closedDuringMove()
      await this.withBackupsPaused(async pausesCycle => {
        if (pausesCycle) await backups.forgetPausedChain()
        await storage.whileReplacing(async () => {
          try {
            await storage.finish()
            await this.withFileClosed(() => storage.restoreFile(), pausesCycle)
          } finally {
            if (storage.isStored) attach()
          }
        })
      })
    } catch (err) {
      if (storage.isStored) {
        if (!resumed && !this.closing) await storage.requireStored().cancelLeaving()
        throw err
      }
      onChanged?.(null)
      throw err
    }
    onChanged?.(null)
  }

  private async withFileClosed(convert: () => Promise<void>, breaksChain: boolean): Promise<void> {
    const { fileConnections } = this.deps
    try {
      await fileConnections.closeForReplacement(READ_DRAIN_TIMEOUT_MS).catch(err => {
        throw err instanceof EncryptionError ? this.readTooLong(err) : err
      })
      await this.convertWithWritesHeld(convert, breaksChain)
    } finally {
      await fileConnections.reopenAfterReplacement()
    }
  }

  private async withBackupsPaused(replace: (pausesCycle: boolean) => Promise<void>): Promise<void> {
    const { backups } = this.deps
    const pausesCycle = await backups.pauseCycle()
    try {
      await backups.pauseCopies()
      await replace(pausesCycle)
    } finally {
      backups.resumeCopies()
      if (pausesCycle) await backups.resumeCycle({ newChain: false })
    }
  }

  private readTooLong(cause: unknown): StorageError {
    return new StorageError(
      `A read holds a connection to database '${this.deps.databaseId}' for more than ${READ_DRAIN_TIMEOUT_MS} ms, so its storage move stops`,
      'STORAGE_CONFLICT',
      cause,
    )
  }

  private convertWithWritesHeld(convert: () => Promise<void>, breaksChain: boolean): Promise<void> {
    const { writerLock, pool, cdc, backups } = this.deps
    return writerLock.run(async () => {
      const writer = pool.acquireWriter()
      await pool.closeReaders(READ_DRAIN_TIMEOUT_MS, 'storage move')
      try {
        if (breaksChain) await backups.forgetPausedChain()
        if (!(await checkpointLog(writer)).emptied) {
          throw new StorageError(
            `Another connection reads database '${this.deps.databaseId}', so its storage move stops`,
            'STORAGE_CONFLICT',
          )
        }
        await pool.closeWriter()
        await convert()
      } finally {
        await reopenPool(pool, cdc)
      }
    })
  }
}
