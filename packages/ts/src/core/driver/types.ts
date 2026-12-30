import type { BackupCycle } from '../backup/cycle.js'
import type { BackupCycleRequest } from '../backup/cycle-options.js'
import type { DatabaseSnapshot } from '../backup/database-snapshot.js'
import type { BackupFileCopy, BackupRunReport, BackupRunRequest } from '../backup/report.js'
import type { BackupScheduleRequest } from '../backup/schedule-request.js'
import type { StorageEngineFactory } from '../storage/engine.js'
import type { WorkerHostOptions } from '../worker/host.js'
import type { ColumnRead, ColumnReadLimits } from './column-reads.js'
import type { DatabaseCopyRequest, DatabaseCopyStep } from './database-copy.js'
import type { DatabaseFileSystem } from './file-system.js'
import type { GroupRunOutcome, GroupRunStatement } from './group-run.js'

export type { DatabaseCopyRequest, DatabaseCopyStep } from './database-copy.js'
export type { GroupRunError, GroupRunOutcome, GroupRunStatement } from './group-run.js'

/** Describes the result of one write through the driver.
 * @public
 */
export interface RunResult {
  /** The number of rows that the statement inserted, updated, or deleted. */
  changes: number
  /** The rowid that SQLite assigned to the last inserted row. */
  lastInsertRowId: number | bigint
  /** The number of rows that SQLite read while it executed the statement, which a driver reporting `rowCounts` sets. */
  rowsRead?: number
  /** The number of rows that SQLite wrote while it executed the statement, which a driver reporting `rowCounts` sets. */
  rowsWritten?: number
}

/**
 * A value that a counted statement call returns, together with the rows that SQLite read and wrote during that call alone.
 *
 * @public
 */
export interface Counted<V> {
  /** The value that the matching uncounted call returns. */
  value: V
  /** The number of rows that SQLite read during the call. */
  rowsRead: number
  /** The number of rows that SQLite wrote during the call. */
  rowsWritten: number
}

/**
 * Distinguishes a caller that runs inside the operation holding the writer
 * from a caller that waits for the writer. A runtime needs async context
 * tracking to make that distinction, and a wrong answer would run one
 * caller's writes inside another caller's transaction.
 */
export interface WriterContext {
  /** Runs an operation and marks it as the one that holds the writer. */
  run<T>(operation: () => T): T
  /** Returns `true` when the caller runs inside the operation that holds the writer. */
  isActive(): boolean
  /** Runs an operation outside the held writer's context, so that its writes stay out of that transaction. */
  exit<T>(operation: () => T): T
}

/**
 * Copies a database to a file or a destination, and schedules repeating copies.
 *
 * @internal
 */
export interface BackupEngine {
  /** Copies the connection's database to a destination path. */
  backup(conn: SQLiteConnection, destPath: string, onFirstStep?: () => void): Promise<BackupFileCopy>
  /** Copies the connection's database to a destination that the caller supplies. */
  copyToDestination(conn: SQLiteConnection, request: BackupRunRequest): Promise<BackupRunReport>
  /** Copies the database of a snapshot to a new file, without a connection. */
  backupSnapshot?(snapshot: DatabaseSnapshot, destPath: string): Promise<BackupFileCopy>
  /** Copies the database of a snapshot to a destination that the caller supplies, without a connection or a local file. */
  copySnapshotToDestination?(snapshot: DatabaseSnapshot, request: BackupRunRequest): Promise<BackupRunReport>
  /** Returns `true` when a full copy streams to the destination without a local file. */
  streamsToDestination(): boolean
  /** Returns a backup cycle that captures the write-ahead log and then checkpoints it. */
  createCycle(request: BackupCycleRequest): BackupCycle
  /** Starts a repeating backup and returns a function that stops it. */
  schedule(conn: SQLiteConnection, request: BackupScheduleRequest): () => void
}

/** Holds the totals for one statement that the driver applies over many parameter sets.
 * @public
 */
export interface BatchSummary {
  /** The number of parameter sets that the driver applied. */
  rowsLoaded: number
  /** The number of rows that those statements inserted, updated, or deleted. */
  changes: number
  /** The number of rows that SQLite read across every parameter set, which a driver reporting `rowCounts` sets. */
  rowsRead?: number
  /** The number of rows that SQLite wrote across every parameter set, which a driver reporting `rowCounts` sets. */
  rowsWritten?: number
}

/** A prepared statement that a driver returns, which you can run many times.
 * @public
 */
export interface SQLiteStatement {
  /** Runs the statement and returns every row. */
  all<T = unknown>(...params: unknown[]): Promise<T[]>
  /** Runs the statement and returns the first row, or undefined when the result is empty. */
  get<T = unknown>(...params: unknown[]): Promise<T | undefined>
  /** Runs the statement as a write and returns the number of changed rows and the last inserted rowid. */
  run(...params: unknown[]): Promise<RunResult>
  /**
   * Runs the statement and returns every row with each integer as a `bigint`,
   * skipping the narrowing that {@link SQLiteStatement.all} applies. The
   * server's wire encoder narrows and tags integers in one pass, so reading raw
   * rows saves the server a second pass over the data. When a driver omits this method,
   * Sirannon calls {@link SQLiteStatement.all}, which gives the same result
   * with the extra pass.
   */
  allRaw?<T = unknown>(...params: unknown[]): Promise<T[]>
  /** Executes the statement and returns every row, with the rows that SQLite read and wrote during this call. A driver reporting `rowCounts` implements it. */
  allCounted?<T = unknown>(...params: unknown[]): Promise<Counted<T[]>>
  /** Executes the statement and returns the first row, with the rows that SQLite read and wrote during this call. A driver reporting `rowCounts` implements it. */
  getCounted?<T = unknown>(...params: unknown[]): Promise<Counted<T | undefined>>
  /**
   * Executes the statement and returns every row with each integer as a `bigint`,
   * with the rows that SQLite read and wrote during this call. A driver
   * reporting `rowCounts` implements it whenever it implements
   * {@link SQLiteStatement.allRaw}.
   */
  allRawCounted?<T = unknown>(...params: unknown[]): Promise<Counted<T[]>>
  /**
   * Executes the statement and returns the details of each result column, in order, with each row as an array of its
   * values in that order. The driver reads one row at a time and stops at the limits that `limits` sets, so that a
   * large result costs no more memory than the rows that the call returns. A driver reporting `columnDetails`
   * implements it, and a driver reporting `rowCounts` also sets the rows that SQLite read and wrote during the call.
   */
  allWithColumns?(limits: ColumnReadLimits, ...params: unknown[]): Promise<ColumnRead>
  /**
   * Returns this statement with a time limit on each of its calls. When a call runs past the limit, the driver
   * interrupts SQLite, which rolls back the write, and the call fails with an `ExecutionTimeoutError` whose code is
   * `EXECUTION_TIMEOUT`. A driver reporting `executionTimeouts` implements it.
   *
   * @param timeLimitMs - The milliseconds that each call can take, above 0 and at most 2147483647.
   * @returns The statement whose calls stop at the time limit.
   */
  withTimeLimit?(timeLimitMs: number): SQLiteStatement
}

/** The batch calls of a connection, each of which stops at a time limit.
 * @public
 */
export type TimeLimitedBatches = Pick<Required<SQLiteConnection>, 'runBatch' | 'runBatchSummary'>

/** One open connection to a SQLite database.
 * @public
 */
export interface SQLiteConnection {
  /** Runs one or more statements and returns no rows. */
  exec(sql: string): Promise<void>
  /** Compiles a statement, so that the caller can run it many times. */
  prepare(sql: string): Promise<SQLiteStatement>
  /** Runs a function inside one transaction, committing when it returns and rolling back when it throws. */
  transaction<T>(fn: (conn: SQLiteConnection) => Promise<T>): Promise<T>
  /** Closes the connection. */
  close(): Promise<void>
  /**
   * Loads a compiled SQLite extension into this connection through the
   * loading function that the runtime provides, so that queries on this connection can
   * call the extension's functions. SQLite registers those functions on the
   * loading connection alone, so load the extension on every connection that
   * calls them. When the runtime has no loading function, the returned promise
   * rejects with an error that names the runtime.
   */
  loadExtension?(extensionPath: string): Promise<void>
  /**
   * Copies this connection's database to a file through SQLite's stepped
   * backup interface, so that writes on this connection can run between
   * steps. SQLite restarts the copy whenever another connection writes to the
   * source, so call this method on the writer connection. The driver throws a
   * `BackupError` when a transaction is open on this connection, because
   * SQLite would copy no pages and still report success. When the runtime has
   * no stepped backup function, the method should reject with a
   * `SirannonError` whose code is `BACKUP_UNSUPPORTED` and whose message names
   * the runtime, as the Node driver does.
   */
  copyDatabase?(request: DatabaseCopyRequest): Promise<DatabaseCopyStep>
  /**
   * `true` when the runtime steps this connection's copy on a thread other
   * than the caller's. A copy on a separate thread can pause until the caller
   * catches up, while a pause on the caller's thread would block the only
   * thread.
   */
  readonly copyRunsOffCallerThread?: boolean
  /** Runs one statement once for each parameter set and returns one result for each set. */
  runBatch?(sql: string, paramsBatch: readonly unknown[][]): Promise<RunResult[]>
  /** Runs one statement once for each parameter set and returns only the totals. */
  runBatchSummary?(sql: string, paramsBatch: readonly unknown[][]): Promise<BatchSummary>
  /**
   * Runs several independent units in one transaction and returns one outcome
   * for each unit, in order. A unit is one write or one whole transaction. A
   * failed unit should leave the other units' writes intact. The driver
   * executes `opening` at the start of every transaction that it begins for
   * the group, outside every unit's savepoint, and leaves its result out of
   * the outcomes.
   */
  runGroup?(
    units: readonly { statements: readonly GroupRunStatement[] }[],
    opening?: GroupRunStatement,
  ): Promise<GroupRunOutcome[]>
  /**
   * Returns this connection's batch calls with a time limit on each call, which the driver enforces as
   * {@link SQLiteStatement.withTimeLimit} does. A driver reporting `executionTimeouts` implements it.
   *
   * @param timeLimitMs - The milliseconds that each call can take, above 0 and at most 2147483647.
   * @returns The batch calls that stop at the time limit.
   */
  withTimeLimit?(timeLimitMs: number): TimeLimitedBatches
  /**
   * Starts recording every row that later writes on this connection insert,
   * update, or delete in the main database, through SQLite's session extension.
   * Sirannon calls it on the writer while it holds the writer, at the instant
   * that a key change copies its snapshot, so the snapshot and the recording
   * start from the same committed state.
   */
  startChangeCapture?(): Promise<void>
  /**
   * Returns the rows that changed since the recording started or since the
   * last call, as a SQLite changeset, and restarts the recording in the same
   * step. Call it only while no transaction is open on the connection.
   */
  takeCapturedChanges?(): Promise<Uint8Array>
  /** Stops the recording that {@link SQLiteConnection.startChangeCapture} started, and drops what it holds. */
  stopChangeCapture?(): Promise<void>
  /**
   * Applies a changeset from {@link SQLiteConnection.takeCapturedChanges} to
   * this connection's database with triggers off, and fails without applying
   * any of it when a change does not match the rows that it expects.
   */
  applyCapturedChanges?(changes: Uint8Array): Promise<void>
  /**
   * Lets this connection write SQLite's schema table and the shadow tables of virtual tables, which SQLite's
   * defensive mode refuses. Sirannon calls it only on a connection that writes the new file of a compaction or a key
   * change, which writes those tables as SQLite's `VACUUM` does.
   */
  permitSchemaWrites?(): Promise<void>
}

/**
 * The SQLite `PRAGMA synchronous` level for a connection. In WAL mode,
 * `normal` keeps the database free of corruption, but a power loss can lose
 * the most recent commits. `full` syncs every commit to disk. `extra` also
 * syncs the directory after SQLite deletes the rollback journal in DELETE
 * journal mode, and it behaves like `full` in WAL mode. `off` passes writes to
 * the operating system without syncing, so use it only for a bulk load that
 * you can run again.
 *
 * @public
 */
export type SynchronousLevel = 'off' | 'normal' | 'full' | 'extra'

/** Settings with which a driver opens one database file.
 * @public
 */
export interface OpenOptions {
  /** `true` to open the file for reads only. */
  readonly?: boolean
  /** Puts the database in write-ahead logging mode unless set to `false`. */
  walMode?: boolean
  /** The writer durability level for the connection. */
  synchronous?: SynchronousLevel
  /**
   * The number of frames in the write-ahead log at which SQLite checkpoints it
   * automatically. Set it to zero when Sirannon captures the database's
   * log, because an automatic checkpoint lets SQLite overwrite frames that the
   * backup has yet to capture.
   *
   * SQLite keeps this setting per connection, so a driver applies it on every
   * open, including after a writer worker restarts.
   */
  walAutoCheckpoint?: number
  /**
   * The 32-byte key of an encrypted database. Sirannon sets it on every open
   * of an encrypted database, and the driver keeps no reference to the key once
   * `open` returns. A driver whose capabilities report `encryption` as false
   * fails such an open with `ENCRYPTION_UNSUPPORTED`.
   */
  encryption?: { key: Uint8Array }
  /**
   * `true` to fail a read with `STORAGE_PAGE_ABSENT` when it needs a page that is only in the object store. Sirannon
   * sets it for a database in object storage mode, when a query asks for the pages on disk alone.
   *
   * @internal
   */
  localPagesOnly?: boolean
}

/** Describes what a driver's runtime supports.
 * @public
 */
export interface DriverCapabilities {
  /** `true` when the runtime can open more than one connection to the same file. */
  multipleConnections: boolean
  /** `true` when the runtime can load SQLite extensions. */
  extensions: boolean
  /** `true` when the runtime can copy an open database through SQLite's stepped backup interface. */
  steppedCopy: boolean
  /**
   * `true` when the driver reports the rows that SQLite read and wrote for
   * every statement, on each `RunResult`, `BatchSummary`, and statement error,
   * and through the counted statement calls such as
   * {@link SQLiteStatement.allCounted}.
   */
  rowCounts: boolean
  /**
   * `true` when the driver encrypts every page of the database file and its
   * log under the 32-byte key that {@link OpenOptions.encryption} carries.
   */
  encryption: boolean
  /**
   * `true` when the driver's statements report the name, declared type, and source of each result column through
   * {@link SQLiteStatement.allWithColumns}. A driver that leaves it unset reports `false`.
   */
  columnDetails?: boolean
  /**
   * `true` when the driver can interrupt a statement that runs past a time limit, through
   * {@link SQLiteStatement.withTimeLimit} and {@link SQLiteConnection.withTimeLimit}. A driver that leaves it unset
   * reports `false`, and Sirannon refuses every call that sets `executionTimeoutMs` on it.
   */
  executionTimeouts?: boolean
}

/**
 * Describes how a worker thread rebuilds the driver, since a function such as
 * the driver's `open` cannot pass to another thread. The worker imports
 * `specifier` and calls the factory named `exportName`, or the default export,
 * with `config`. `specifier` should be importable from the worker, and
 * `config` should be a value that `structuredClone` accepts.
 *
 * @public
 */
export interface DriverWorkerEntry {
  /** The module that the worker imports to rebuild the driver. */
  specifier: string
  /** The name of the factory export that the worker calls, or the default export when unset. */
  exportName?: string
  /** The value that the worker passes to that factory, which has to be a value that `structuredClone` accepts. */
  config?: unknown
}

/** Describes how Sirannon opens SQLite on one runtime.
 * @public
 */
export interface SQLiteDriver {
  /** The features that this driver's runtime supports. */
  readonly capabilities: DriverCapabilities
  /** Opens a database file and returns a connection to it. */
  open(path: string, options?: OpenOptions): Promise<SQLiteConnection>
  /** The entry through which a worker thread rebuilds this driver. */
  readonly worker?: DriverWorkerEntry
  /**
   * Starts a worker thread for writes and returns a connection whose calls run
   * on that thread. Only a driver whose runtime has threads implements this
   * method, so a bundle for a runtime without threads leaves out the worker code.
   */
  startWriterHost?(path: string, options: OpenOptions, hostOptions?: WorkerHostOptions): Promise<SQLiteConnection>
  /** Returns the `WriterContext` that distinguishes the caller holding the writer from a caller waiting for it. */
  createWriterContext?(): WriterContext
  /**
   * Returns the engine that copies a database to a file. Sirannon passes the
   * driver back in, so that the engine can open a separate connection for a
   * streamed copy, which loads the extension that moves the bytes.
   */
  createBackupEngine?(driver: SQLiteDriver): BackupEngine
  /**
   * Returns an extension path in absolute form. When `load_extension` receives
   * a bare name, the dynamic linker searches the system library paths and can open a
   * different library from the one that the operator named.
   */
  resolveExtensionPath?(extensionPath: string): string
  /** The file operations that a key change and its recovery perform, which a driver for a runtime with a file system supplies. */
  readonly files?: DatabaseFileSystem
  /**
   * Watches a database file and its journals for writes from any process, and calls `onChange` after each one, so
   * that a change subscription reads the change log only when the file changes. Sirannon reads the log for no other
   * reason while the watch works, so the method has to report every write, including one whose file event the
   * runtime dropped, which it can find by comparing the files' sizes and modification times on a timer.
   *
   * Sirannon reads the change log once per `cdcPollInterval` instead when the driver has no such method, when the
   * method returns `null`, and after it calls `onLost`.
   *
   * @param path - The database file.
   * @param onChange - The function to call after a write, which returns at once.
   * @param onLost - The function to call once when the watch fails, after which the driver stops calling `onChange`.
   * @returns The function that stops the watch, or `null` when the runtime cannot watch this file.
   */
  watchDatabaseFile?(path: string, onChange: () => void, onLost: () => void): (() => void) | null
  /**
   * Returns the engine that keeps whole databases in an object store. Only a driver whose SQLite can wait for a page
   * from the store implements this method.
   *
   * @internal
   */
  createStorageEngine?: StorageEngineFactory
}
