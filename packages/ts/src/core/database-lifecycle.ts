import type { ChangeRetentionOptions } from './cdc/device-retention.js'
import { closeDatabaseRuntime, type DatabaseRuntime } from './database-create.js'
import { ReadOnlyError, SirannonError } from './errors.js'
import type { DatabaseOptions } from './types.js'

/**
 * Gives every open database its identity, its file, the checks that each
 * method makes before it does any work, and the methods that close the
 * database.
 *
 * Open a database through {@link Sirannon.open}, which returns a
 * {@link Database} that extends this class.
 *
 * @public
 */
export class DatabaseLifecycle {
  /** The identifier that this database was opened under. */
  readonly id: string
  /** The file path of the SQLite database. */
  readonly path: string
  /** Whether this database rejects writes. */
  readonly readOnly: boolean

  /**
   * The retention settings that this database was opened with, which form an empty object when the caller set none.
   *
   * @internal
   */
  readonly changeRetention: ChangeRetentionOptions

  /**
   * The pool, locks, and controllers that this database sends its work through.
   *
   * @internal
   */
  protected readonly runtime: DatabaseRuntime
  /**
   * The functions that Sirannon calls while this database closes.
   *
   * @internal
   */
  protected readonly closeListeners: (() => void | Promise<void>)[] = []
  private closing: Promise<void> | null = null

  protected constructor(id: string, path: string, runtime: DatabaseRuntime, options?: DatabaseOptions) {
    this.id = id
    this.path = path
    this.runtime = runtime
    this.readOnly = options?.readOnly ?? false
    this.changeRetention = {
      ...(options?.cdcRetention === undefined ? {} : { cdcRetention: options.cdcRetention }),
      ...(options?.deviceCursorRetention === undefined ? {} : { deviceCursorRetention: options.deviceCursorRetention }),
      ...(options?.maxChangesHeldForDevice === undefined
        ? {}
        : { maxChangesHeldForDevice: options.maxChangesHeldForDevice }),
    }
  }

  /**
   * Registers a function that Sirannon calls while this database closes.
   *
   * @param fn - The function to call during {@link DatabaseLifecycle.close}.
   * @returns A function that removes this listener.
   *
   * @internal
   */
  addCloseListener(fn: () => void | Promise<void>): () => void {
    this.ensureNotClosed()
    this.closeListeners.push(fn)
    return () => {
      const index = this.closeListeners.indexOf(fn)
      if (index >= 0) this.closeListeners.splice(index, 1)
    }
  }

  /**
   * Closes every connection that this database opened, and stops delivering changes to its subscriptions.
   *
   * When you call this while an earlier close is still under way, the call
   * waits for that close and settles with the same result, so no connection
   * from this database remains open on the file once any call returns.
   *
   * @returns A promise that resolves once every connection is closed, or rejects with the error from a connection that failed to close.
   */
  close(): Promise<void> {
    if (this.runtime.writerLock.isHeld() || this.runtime.replicationEngines.writes?.inTransaction())
      return Promise.reject(
        new SirannonError('Close the database after its write callback returns', 'WRITER_HELD_BY_CALLBACK'),
      )
    this.ensureWriterCanWait()
    this.closing ??= closeDatabaseRuntime(this.runtime, this.closeListeners)
    return this.closing
  }

  /**
   * True once {@link DatabaseLifecycle.close} has started on this database.
   */
  get closed(): boolean {
    return this.closing !== null
  }

  /**
   * The most read connections that the pool opens, which it opens as reads need them. The count is zero while a key
   * change has closed the readers, and for a driver that opens one connection per file.
   */
  get readerCount(): number {
    return this.runtime.pool.readerCount
  }

  /**
   * Throws when this database is closed, is loading a snapshot, or rejects writes.
   *
   * @internal
   */
  protected ensureWritable(): void {
    this.ensureOpen()
    if (this.readOnly) throw new ReadOnlyError(this.id)
    if (this.runtime.replicationEngines.deferred && !this.runtime.replicationEngines.writes)
      throw new SirannonError('The database is waiting for its replication group', 'REPLICATION_ERROR')
  }

  /**
   * Throws when this database is closed or is loading a snapshot.
   *
   * @internal
   */
  protected ensureOpen(): void {
    this.ensureNotClosed()
    if (this.runtime.sync.snapshotLoadBlocked) {
      throw new SirannonError(
        `Database '${this.id}' is replacing its data from a sync snapshot; retry once the snapshot load completes`,
        'SNAPSHOT_IN_PROGRESS',
      )
    }
  }

  /**
   * Throws when this database is closed.
   *
   * @internal
   */
  protected ensureNotClosed(): void {
    if (this.closing !== null) {
      throw new SirannonError(`Database '${this.id}' is closed`, 'DATABASE_CLOSED')
    }
  }

  /**
   * Throws `WRITER_HELD_BY_CALLBACK` while a transaction callback holds the writer on a driver that has no async
   * context to tell the calls that the callback makes from the calls of other callers, so that a call that the callback awaits fails at once
   * and never waits for the callback to end.
   *
   * @internal
   */
  protected ensureWriterCanWait(): void {
    const refusal = this.runtime.writerLock.callerRefusal()
    if (refusal !== null) throw refusal
  }
}
