# Sirannon Core Specification

The core layer manages named databases, connection pooling, write serialisation, query execution, change data capture, live queries, hooks, lifecycle, migrations, bulk loading, backups, and metrics. Every Sirannon implementation must follow these contracts.

---

## Registry (Sirannon)

The registry is the top-level object that manages many named databases, each identified by a unique string ID.

```text
Sirannon {
  constructor(options: SirannonOptions)

  open(id: string, path: string, options?: DatabaseOptions): async -> Database
  close(id: string): async -> void
  get(id: string): Database or null
  resolve(id: string): async -> Database or null
  has(id: string): boolean
  databases(): Map<string, Database>
  registryMigrations(): async -> List<Migration>
  clearStorageCache(path: string): async -> number          -- see 10-object-storage.md
  shutdown(): async -> void

  onBeforeQuery(hook): DisposeFn
  onAfterQuery(hook): DisposeFn
  onBeforeConnect(hook): DisposeFn
  onDatabaseOpen(hook): DisposeFn
  onDatabaseClose(hook): DisposeFn
}

SirannonOptions {
  driver:        SQLiteDriver          (required)
  hooks?:        HookConfig
  metrics?:      MetricsConfig
  lifecycle?:    LifecycleConfig
  migrations?:   List<Migration> or (() -> List<Migration>, sync or async)
  writerWorker?: boolean or WriterWorkerOptions
  writerPoolSize?: number
  cdcRetention?:            number
  deviceCursorRetention?:   number
  maxChangesHeldForDevice?: number
  rowExpiry?:               RowExpiry
  storageLimits?:           StorageLimits  -- see 10-object-storage.md
}
```

A registry with `rowExpiry` must apply [Row Expiry](#row-expiry) to every database that it opens.

A `writerWorker`, `cdcRetention`, `deviceCursorRetention`, or `maxChangesHeldForDevice` on the registry is the default for every database it opens; the same field in `DatabaseOptions` overrides it for that database, whether a caller passes those options to `open` or a lifecycle resolver returns them per database.

The registry constructor must fail with `INVALID_WRITER_WORKER` unless `writerPoolSize` is an integer from 1 to 2^53 - 1. While `writerPoolSize` is set, `writerWorker` must default to on (see [Shared Writer Threads](#shared-writer-threads)).

- **open** opens the file at `path` and registers it under `id`. A duplicate `id` (registered or opening) fails with `DATABASE_ALREADY_EXISTS`; a shut-down registry fails with `SHUTDOWN`. `open` creates the connection pool, fires `beforeConnect` then `databaseOpen`, and, when a registry `migrations` set is declared, applies every pending migration before registering the database (see [Registry Migrations](#registry-migrations)). No caller may observe a database through `get`, `resolve`, or `databases()` before its migrations complete.
- **close** closes the database under `id` and fires `databaseClose`. An unknown `id` fails with `DATABASE_NOT_FOUND`.
- **get** returns the registered database, or null. It is synchronous and has no side effect beyond marking the database recently used.
- **resolve** returns the registered database, or auto-opens it through the lifecycle resolver when one is configured, or returns nothing. Concurrent `resolve` calls for the same unregistered `id` share one auto-open: the first performs the open and its migrations, and every concurrent call receives the same result or error.
- **has** reports whether `id` is registered.
- **databases** returns a copy of the registered map.
- **registryMigrations** returns the resolved registry migration set.
- **shutdown** closes every database and marks the registry shut down; it is idempotent and fails with `SHUTDOWN_ERROR` when a close fails. After shutdown, `open` and `close` fail with `SHUTDOWN`, while `get`, `has`, and `resolve` report no database.

---

## Database

A single database backed by a SQLite file or an in-memory database.

```text
Database {
  readonly id: string
  readonly path: string
  readonly readOnly: boolean
  readonly closed: boolean
  readonly readerCount: number

  query<T>(sql, params?, options?): async -> List<T>
  queryOne<T>(sql, params?, options?): async -> T or null
  queryWithColumns(sql, params?, options?): async -> QueryWithColumnsResult
  execute(sql, params?, options?): async -> ExecuteResult
  executeBatch(sql, paramsBatch, options?): async -> List<ExecuteResult>
  executeTransaction(statements, options?): async -> List<ExecuteResult>
  transaction<T>(fn: (tx: Transaction) -> async T, options?): async -> T
  bulkLoad(sql, paramsBatch, options?): async -> BulkLoadResult
  checkpoint(): async -> CheckpointResult

  applyChanges(batch, resolver?): async -> ApplyResult     -- see 08-device-sync.md
  deviceSync(): DeviceSyncPort                              -- see 08-device-sync.md

  watch(table): async -> void
  unwatch(table): async -> void
  on(table): SubscriptionBuilder
  live<T>(sql, params?, options?): async -> LiveQuery<T>

  migrate(migrations): async -> MigrationResult
  rollback(migrations, version?): async -> RollbackResult
  appliedMigrations(): async -> List<AppliedMigrationRow>

  backup(destPath): async -> BackupFileReport
  backupTo(options): async -> BackupRunReport
  backupCapabilities(): BackupCapabilities
  scheduleBackup(options): void
  captureBackupChanges(): async -> BackupRunReport or null
  backupChain(): async -> List<BackupChain>
  backupStatus(): BackupCycleStatus
  verifyBackup(name): async -> BackupVerifyResult
  backupLocation(): BackupChainLocation
  backupRestorePlan(moment): async -> BackupRestorePlan
  backupPiecesSafeToDelete(options?): async -> List<BackupChainRecord>
  loadExtension(extensionPath): async -> void
  encryptionStatus(): async -> EncryptionStatus
  changeEncryption(change: EncryptionChange): async -> EncryptionStatus
  compact(): async -> CompactionResult
  storageStatus(): StorageStatus or null                    -- see 10-object-storage.md
  changeStorage(storage: StorageOptions or null): async -> StorageStatus or null  -- see 10-object-storage.md
  uploadToStorage(): async -> void                          -- see 10-object-storage.md
  holdStorage(options: { expiresInMs: number }): async -> StorageHold  -- see 10-object-storage.md
  releaseStorageHold(holdId: string): async -> void         -- see 10-object-storage.md
  clearStorageCache(): async -> number                      -- see 10-object-storage.md

  onBeforeQuery(hook): DisposeFn
  onAfterQuery(hook): DisposeFn
  addCloseListener(fn): void
  close(): async -> void
}

DatabaseOptions {
  readOnly?:        boolean          (default: false)
  readPoolSize?:    number           (default: 4, recommended)
  connectionIdleTimeout?: number     (default: 30_000 ms, recommended)
  walMode?:         boolean          (default: true)
  synchronous?:     SynchronousLevel (default: 'normal')
  cdcPollInterval?: number           (default: 50 ms, recommended)
  cdcRetention?:    number           (default: 3_600_000 ms, recommended)
  deviceCursorRetention?:   number   (default: 2_592_000_000 ms)  -- see 08-device-sync.md
  maxChangesHeldForDevice?: number   (default: 0, unlimited)      -- see 08-device-sync.md
  writerWorker?:    boolean or WriterWorkerOptions (default: off)
  backups?:         BackupCycleOptions (default: off)
  encryption?:      EncryptionOptions (default: off)
  replicated?:      boolean          (default: false)  -- see Replicated Migrations
  maxSizeBytes?:    number           (default: no limit)  -- see Size Limit
  connectionSettings?: ConnectionSettings (default: SQLite's values)  -- see Connection Settings
  storage?:         StorageOptions   (default: off)  -- see 10-object-storage.md
}

ExecuteResult { changes: number, lastInsertRowId: number or bigint }
Params        = Map<string, any> or List<any>

QueryWithColumnsOptions { readConcern?, executionTimeoutMs?: number, localPagesOnly?: boolean, maxRows?: number, maxBytes?: number }
QueryWithColumnsResult  { columns: List<ColumnDetail>, rows: List<List<any>>, truncated: 'rows' or 'bytes' or null }   -- ColumnDetail: see 01-driver.md
```

- **query / queryOne** run a read on a reader connection and fire query hooks. `queryOne` returns the first row or null.
- **queryWithColumns** runs a read as `query` does and returns the details of each result column, together with each row as a list of values in column order (see [Column Reads](#column-reads)).
- **execute** runs one write on the writer connection. A read-only database fails with `READ_ONLY`. [Group commit](#group-commit) coalesces writes.
- **executeBatch** runs `sql` once per parameter set in one writer transaction, returning one result each; the batch is atomic.
- **executeTransaction** runs a fixed list of statements atomically, sharing a group commit when every statement is groupable.
- **transaction** runs `fn` inside one writer transaction, committing on success and rolling back on failure. Once `fn` returns or throws, every call on its `Transaction` fails with `TRANSACTION_CLOSED`. Where the runtime can tell the calls that `fn` makes apart from other callers, a write that `fn` makes through the database joins the transaction inside a separate savepoint. Where it cannot, every call through the database that needs the writer must fail at once with `WRITER_HELD_BY_CALLBACK` while `fn` holds the writer, whoever makes the call, so that a call that `fn` awaits never waits for `fn` to end.
- **bulkLoad** loads many rows at relaxed durability; see [Bulk Load](#bulk-load).
- **checkpoint** copies the write-ahead log into the database file and reports whether a reader stopped it; see [Checkpoint](#checkpoint).
- **watch** installs CDC triggers on the table and starts the poll loop. **unwatch** removes them and stops polling once no table is watched. **on** returns a subscription builder; a subscription receives events only for tables that are watched.
- **watch**, **unwatch**, and **on** match the table name against the schema in any ASCII letter case, as SQLite does, and the triggers record each change under the name that the schema stores. `watch` must fail with `CDC_ERROR` when the name matches no ordinary table, so a view and a virtual table both fail. `watch` and `unwatch` must fail with `CDC_ERROR`, naming the trigger and its tables, when the call would leave a trigger writing to both watched and unwatched tables, or when the database holds a trigger whose body Sirannon cannot read (see [Triggers During Apply](03-replication.md#triggers-during-apply)).
- **live** returns a query result that change events keep current; see [Live Queries](#live-queries).
- **encryptionStatus** and **changeEncryption** report and change how the file is encrypted; see [Encryption](#encryption).
- **compact** replaces the database file with a copy that leaves out the file's free pages; see [Compaction](#compaction).
- While a replication engine is attached, `execute`, `executeBatch`, `executeTransaction`, `transaction`, `migrate`, and `rollback` must run through that engine, and the engine must run a write from outside a `transaction` callback only while the writer holds no open transaction. Inside the callback, a call through the database must join the callback's transaction, a failing statement that the callback catches must undo only its own writes and change-log entries, and a read must return the callback's uncommitted writes.
- **query options** carry `writeConcern` and `readConcern`. The core layer passes them to hooks and, for a replication execution target, to the replication engine, which enforces their meaning (see [03-replication.md](03-replication.md)). Plain core execution does not otherwise act on them.
- **executionTimeoutMs** in the options of `query`, `queryOne`, `queryWithColumns`, `execute`, `executeBatch`, `executeTransaction`, `transaction`, and `bulkLoad` limits how long the call executes; see [Execution Time Limits](#execution-time-limits).
- **localPagesOnly** in the options of `query`, `queryOne`, and `queryWithColumns` limits a read to the pages on the local disk; see [Object Storage](10-object-storage.md#reads).
- **close** stops CDC polling, cancels scheduled backups, drains pending grouped writes, captures the change log a final time, closes the pool, and runs close listeners. Afterwards every method fails with `DATABASE_CLOSED`. While a device-sync snapshot load is in progress, reads and writes fail with `SNAPSHOT_IN_PROGRESS` (see [08-device-sync.md](08-device-sync.md)).

---

## Group Commit

The writer coalesces writes submitted concurrently, so one `fsync` commits many. The writer forms a group from the statements waiting when a commit finishes; the accumulation window is the duration of the previous commit, with no timer. The writer groups only data-modifying statements (`INSERT`, `UPDATE`, `DELETE`, `REPLACE`), and runs DDL, PRAGMA, and every other statement alone. A group holds at most 1000 statements (recommended). The group runs as one transaction, and a savepoint isolates a statement that fails before commit, so only that unit fails. When the commit fails and the transaction stays open, none of the group reaches disk, so the writer rolls the group back and reruns each unit that succeeded in a separate transaction. When only one unit succeeded, the writer fails that unit with the commit error and reruns nothing. When the commit fails and no transaction remains open, the commit may already be on disk, so the writer fails every unit that succeeded and must retry none of them. A replication engine must group its writes as [Grouped Commits](03-replication.md#grouped-commits) requires.

---

## Connection Pool

The pool holds one writer connection and a set of reader connections.

| Parameter | Default | Description |
|-----------|---------|-------------|
| `readPoolSize` | 4 (recommended) | The most reader connections that the pool opens. |
| `connectionIdleTimeout` | 30,000 ms (recommended) | How long the pool goes without a read before it closes its readers, and without a read or a write before it closes its writer; `0` keeps every connection open. |
| `readOnly` | `false` | Skip the writer connection. |
| `walMode` | `true` | WAL mode on the writer. |

Creation rules:

1. When not read-only, create one writer with WAL mode.
2. When the driver reports `multipleConnections`, open each reader read-only when a read needs one: on a writable database, open the first reader on the first read and another whenever every open reader is busy, up to `max(readPoolSize, 1)`, and on a read-only database, open the first reader at creation. Otherwise create no readers and route reads through the writer under the writer lock, except that a read-only database with `maxSizeBytes` opens one reader at creation.

`acquireReader` returns the next open reader by round-robin, or the writer when the driver does not report `multipleConnections`, and fails with `CONNECTION_POOL_ERROR` when the pool is closed. When the pool holds no open reader, an implementation must open one before it acquires a reader for a read. `acquireWriter` returns the writer and fails with `CONNECTION_POOL_ERROR` when the pool is closed or read-only. `connections` returns the writer and every reader, for work that must apply to the whole pool, and fails with `CONNECTION_POOL_ERROR` when the pool is closed.

A writer lock serialises write work on the writer connection, so grouped writes, transactions, migrations, and extension loads never overlap. A backup takes that lock to start its copy and releases it once the copy's first step completes, so writes made after that step run in the gaps between the steps that follow.

- After `connectionIdleTimeout` without a read, the pool must close its readers once all reads finish, except for the first reader of a read-only database.
- After the same interval without a read or a write, a pool that supports multiple connections must close the writer unless one of the following rules requires it to stay open.
- The pool must keep the writer open for an in-memory database, a URI path, a dedicated writer worker, or a private replication engine.
- The pool must keep the writer open during a backup copy, key change, or compaction.
- With continuous backups, the pool must keep the writer open unless it shares writer workers and confirms under the writer lock that the cycle has finished its checkpoint, the log is empty, and no capture awaits delivery.
- The pool must request an early capture on idle only if the operator enables scheduled captures.
- The writer lock must reopen the writer once before the next operation, regardless of how many callers request it.
- The database must keep subscriptions and device connections open while the pool holds no connections.
- The pool must reopen a connection on the next read, write, or file change.
- A connection must retain each connection-specific `PRAGMA` setting until it closes or the caller changes it.

---

## Size Limit

`maxSizeBytes` is the largest size in bytes that the main database file may reach.

- An open must fail with `INVALID_SIZE_LIMIT` before it creates or opens the file unless `maxSizeBytes` is an integer from 1 to 2^53 - 1, and a registry must then release that `id`.
- An implementation must set `PRAGMA max_page_count` on every connection to `floor(maxSizeBytes / page_size)`, capped at 4,294,967,294, with a minimum of 1.
- A writable connection must set `max_page_count` before it turns on WAL mode.
- A writable open of an empty file must fail with `DATABASE_SIZE_LIMIT`, and write no page, when the limit is smaller than one page.
- A writable open must fail with `DATABASE_OVERSIZED` when the file holds more pages than the limit, including when the driver can open the file only read-only.
- After `DATABASE_OVERSIZED`, an open that the caller did not make read-only must return the database read-only.
- A read-only open must leave the journal mode unchanged, and each connection of a read-only database with `maxSizeBytes` must turn on `PRAGMA query_only`.
- A write that would take the file past the limit must fail with `DATABASE_SIZE_LIMIT` and commit none of its changes, including in a [group commit](#group-commit).
- After the first `DATABASE_SIZE_LIMIT` in a transaction, every later statement and the commit must fail with that error, even when the callback catches the first one.
- A migration or a migration rollback that reaches the limit must roll back and fail with `DATABASE_SIZE_LIMIT`.
- A server must answer `DATABASE_SIZE_LIMIT` with HTTP 507 (see [05-server.md](05-server.md#http-status-codes)).

---

## Connection Settings

```text
ConnectionSettings {
  secureDelete?:  boolean or 'fast'
  cacheSizeKiB?:  number
  busyTimeoutMs?: number
}
```

- An open must fail with `INVALID_CONNECTION_SETTINGS` before it creates or opens the file unless `connectionSettings` is an object with only these fields, and a registry must then release that `id`.
- `secureDelete` must be a boolean or `'fast'`, `cacheSizeKiB` an integer from 1 to 2,147,483,647, and `busyTimeoutMs` an integer from 0 to 2,147,483,647.
- An implementation must apply each given setting to every connection before its first use, including a reopened connection and the connection of a restarted writer worker.
- `secureDelete` must set `PRAGMA secure_delete` to `1`, `0`, or `FAST`, `cacheSizeKiB` must set `PRAGMA cache_size` to the negated value, and `busyTimeoutMs` must set `PRAGMA busy_timeout`.
- An open must fail with `INVALID_CONNECTION_SETTINGS` when SQLite returns a different value for a setting after the implementation applies it.
- A `PRAGMA` statement that sets a pragma from `connectionSettings`, or `max_page_count`, `page_size`, or `query_only` while [Size Limit](#size-limit) sets them, must fail with `FORBIDDEN_SQL` in any syntax and with any schema name.
- A query of one of those pragmas must succeed.

---

## Writer Worker

SQLite's write path is synchronous: a commit waiting on `fsync`, a checkpoint, or a long DDL statement blocks its thread. The writer worker moves writer execution off the caller's thread, and it leaves reads on the reader connections. The isolation mechanism is implementation-defined; the option shape, the queue bound, the deadline outcomes, and the error codes below are normative.

```text
WriterWorkerOptions {
  maxPendingWrites?: number  (default: 1024)
  writeTimeoutMs?:   number  (default: 30_000, 0 disables)
  maxRestarts?:      number  (default: 5)
}
```

`maxPendingWrites` must be at least 1, `writeTimeoutMs` at least 0, `maxRestarts` at least 0; a value that fails validation fails with `INVALID_WRITER_WORKER`. Enabling the worker with a driver that cannot run the writer this way fails at open with `WRITER_WORKER_UNSUPPORTED`.

- **Queue bound.** A write that arrives while `maxPendingWrites` writes are in flight fails with `WRITE_OVERLOADED` before it reaches the worker. The rejection is definite (the write never started, so a retry is safe) and carries a retry-after hint (recommended 1000 ms).
- **Deadline.** An implementation must never terminate the worker or interrupt a statement when the `writeTimeoutMs` deadline expires. It interrupts a statement only when the call's `executionTimeoutMs` passes, so the worker must apply that limit to each statement that it executes for the call. When the deadline expires, exactly one outcome follows: the work had not started, so an implementation skips it and the call fails with `WRITE_OVERLOADED` (definite, retryable); or the result arrives within one further deadline (within twice `writeTimeoutMs`) and an implementation delivers it as a normal completion; or the work is still unresolved and the call fails with `WRITER_WORKER_TIMEOUT` (indeterminate, so a non-idempotent write must be reconciled before retry). A deadline on open or close rejects with `WRITER_WORKER_TIMEOUT`.
- **Crash and restart.** A crash or exit rejects every in-flight write with `WRITER_WORKER_EXIT` and respawns the worker, and an uncaught error on the worker's thread must count as a crash; a completed write resets the fault count; past `maxRestarts` faults, writes fail with `WRITER_WORKER_FATAL`. A crash inside a `transaction` callback rolls that transaction back, and every later statement of the callback and its commit fail with `WRITER_WORKER_EXIT`, so nothing from that transaction commits. A write with no worker available fails with `WRITER_WORKER_UNAVAILABLE`, after close with `WRITER_WORKER_CLOSED`, and a failed handoff with `WRITER_WORKER_POST_FAILED`.

### Shared Writer Threads

- Without `writerPoolSize`, each writer worker must run on a dedicated thread.
- With `writerPoolSize`, the registry must run every writer worker on at most `writerPoolSize` threads.
- A database must start a new thread while fewer than `writerPoolSize` threads exist, and otherwise join the thread with the fewest databases.
- A thread must stop once no database uses it.
- Each database on a shared thread must keep a separate writer connection, size limit, connection settings, and transaction.
- When a shared thread crashes or exits, every database on it must reject its in-flight writes with `WRITER_WORKER_EXIT` and restart its worker under its `maxRestarts`.

---

## Query Execution

### Statement Cache

Each connection caches prepared statements. The recommended capacity is 128 with oldest-first eviction; a failed preparation removes the entry. The eviction strategy is implementation-defined but must return correct results for repeated queries.

### Parameter Normalisation

Before binding, omitted parameters become an empty list, a list passes through, and an implementation wraps a named-parameter object in a single-element list for engines that bind named-parameter objects positionally.

### Column Reads

`queryWithColumns` must run its read on the connection that `query` uses, under the same read concern, query hooks, statement guard, and metrics. It must fail with `INVALID_READ_LIMIT`, before it reads any row, when `maxRows` or `maxBytes` is anything other than an integer from 0 to 2^53 - 1. It must fail with `COLUMN_DETAILS_UNSUPPORTED` when the driver's `columnDetails` capability is `false`. It must count 8 bytes towards `maxBytes` for every value, and it must add the length of the UTF-8 encoding of each TEXT value and the length of each BLOB. It must stop with `truncated` set to `rows` when its answer has `maxRows` rows and the result has another row. It must leave out the first row that would take the count past `maxBytes`, and stop there with `truncated` set to `bytes`. When both limits stop the read at the same row, `truncated` must be `rows`, and when the read returns every row, `truncated` must be null. [column-reads.json](test-vectors/column-reads.json) holds the byte counts and the stopping points.

### Execution Time Limits

`executionTimeoutMs` sets the most milliseconds that a call can take on its connection, across every statement of the call's transaction and the time between them. An implementation must fail a call with `INVALID_EXECUTION_TIMEOUT` when `executionTimeoutMs` is anything other than an integer from 1 to 2,147,483,647, and with `EXECUTION_TIMEOUT_UNSUPPORTED` when the call sets a limit on a driver whose `executionTimeouts` capability is `false`, in both cases before it executes any statement, including for an `executeTransaction` call with no statements. A replication engine must apply the limit to the reads and writes that it executes, and [Write Forwarding](03-replication.md#write-forwarding) covers a forwarded write. When the limit passes, an implementation must interrupt the statement that is executing, roll back the call's transaction, refuse every later statement and the commit of that transaction, and fail the call with `EXECUTION_TIMEOUT`. A statement that a limited `transaction` callback executes through the database, a read included, must take its limit from the time that the callback has left, and when a write that joined the callback times out, an implementation must roll back the whole transaction of the callback. An implementation must check the time left before each statement and before `COMMIT`, and it must not interrupt `COMMIT`, so that a call that fails with `EXECUTION_TIMEOUT` writes nothing. An implementation must commit a write with a limit alone, outside [group commit](#group-commit).

### Reserved Identifiers

The query API must reject any statement that reaches Sirannon's internal tables. An identifier beginning with `_sirannon` is reserved, and a read or write against it must fail with `FORBIDDEN_SQL`, whether the statement spells it bare, quoted, or as a string that SQLite reads as a name. The `sqlite_` catalogue is readable, and a statement that modifies it must fail with the same code. The write verbs for the catalogue rule are `insert`, `update`, `delete`, `replace`, `create`, `alter`, `drop`, `vacuum`, and `reindex`. An `ATTACH` or `DETACH` statement and a `VACUUM` statement with an `INTO` clause must fail with that code too, as must a `PRAGMA` statement on `writable_schema`, `temp_store_directory`, `data_store_directory`, or `wal_checkpoint`, whether it spells the pragma's name bare, quoted, or as a string. The message for `wal_checkpoint` must point the caller to [`checkpoint`](#checkpoint), because a checkpoint on a reader connection can restart a backup copy from page one, and on a database with `backups` any checkpoint outside the cycle can empty the log before the cycle captures it. A statement whose first word is `BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT`, or `RELEASE` must fail with `FORBIDDEN_SQL` as well, because a transaction that a caller opens on a pooled connection would take in the statements of every caller after it, and its message must point the caller to `transaction` and `executeTransaction`. A statement that creates or drops a temporary table, view, index, or trigger must fail with the same code, whether it writes `TEMP` or `TEMPORARY` or names the `temp` schema bare or quoted, because that object would outlast the statement on a connection that later callers share and could hide a table of the same name from them; its message must point the caller to a regular table inside `transaction`. The `END` that closes a `CREATE TRIGGER` body belongs to that statement, so the guard must accept it. The query API must apply each of these rules to the statement that follows an `EXPLAIN` or `EXPLAIN QUERY PLAN` prefix, and it must skip a leading byte-order mark before it reads the first word. Internal connections bypass this guard, so that change tracking, migrations, and replication continue to maintain the internal tables, although the SQL text of a migration must pass the transaction and temporary object rules (see [Execution](#execution)).

A `PRAGMA` statement on a pragma whose name begins with `sirannon_` must fail with `FORBIDDEN_SQL` outside the string `up` and `down` SQL of a migration.

The query API must fail a `VACUUM` statement that has no `INTO` clause with `FORBIDDEN_SQL` while the change log records the rows of a watched table under the SQLite `rowid` (see [Triggers](#triggers)), whether the database or a replication engine executes the statement. The message for that refusal must point the caller to [`compact`](#compaction).

---

## Tagged Value Encoding (Normative)

JSON cannot carry two SQLite value types without loss: integers outside the safe range -(2^53 - 1) to 2^53 - 1 lose precision as IEEE 754 doubles, and JSON has no binary type. Wherever a column value crosses the wire, or an implementation stores it in the change log as JSON, these two values take tagged envelopes:

```text
IntegerEnvelope { "__sirannon_int":  string }   -- exact decimal, 1 to 19 digits, optional leading '-'
BlobEnvelope    { "__sirannon_blob": string }   -- uppercase hexadecimal, two digits per byte
```

An integer inside the safe range is a plain JSON number; an integer outside it takes an `IntegerEnvelope`. Every BLOB takes a `BlobEnvelope`; an empty string encodes an empty BLOB. All other value types keep their natural JSON form. An implementation must encode a TEXT value as a JSON string, including a value that a SQLite JSON function returns. A consumer treats a JSON object with exactly one key, `__sirannon_int` or `__sirannon_blob` and a string value, as an envelope and decodes it; envelopes appear only where a column value is expected, so a stored TEXT value that resembles one serialises as a JSON string and cannot collide. An implementation must reject a malformed envelope payload, and must neither bind nor decode it. [Query result rows and bind parameters](05-server.md#value-encoding), change events, and device-sync change batches all use this encoding.

---

## Change Data Capture (CDC)

CDC records row-level changes with SQLite triggers that write to a tracking table, which a poll loop reads and dispatches to subscribers.

### Change Log

The tracking table is `_sirannon_changes`:

```sql
CREATE TABLE _sirannon_changes (
  seq         INTEGER PRIMARY KEY AUTOINCREMENT,
  table_name  TEXT NOT NULL,
  operation   TEXT NOT NULL,
  row_id      TEXT NOT NULL,
  changed_at  REAL NOT NULL DEFAULT (unixepoch('subsec')),
  old_data    TEXT,
  new_data    TEXT,
  node_id     TEXT NOT NULL DEFAULT '',
  tx_id       TEXT NOT NULL DEFAULT '',
  hlc         TEXT NOT NULL DEFAULT ''
)
```

`changed_at` is seconds since the Unix epoch. The `node_id`, `tx_id`, and `hlc` columns are always present and carry the sync metadata described in [08-device-sync.md](08-device-sync.md); an unstamped local change has all three empty. Implementations create indexes on `changed_at`, `node_id`, and `hlc`.

When a column value in the change log is a JSON array, a JSON boolean, or a JSON object that is not a valid envelope, an implementation must decode it as the TEXT of that JSON. It must decode a JSON number in a column with TEXT affinity as the TEXT of that number. When an implementation cannot parse a change, it must report the change to every affected subscriber or device, and it must deliver the changes after it.

### Triggers

For each watched table, an implementation installs three `AFTER` triggers, named `_sirannon_trg_{table}_insert`, `_sirannon_trg_{table}_update`, and `_sirannon_trg_{table}_delete`, where `{table}` is the name that the schema stores. Each inserts a change row with:

- `operation`: `'INSERT'`, `'UPDATE'`, or `'DELETE'` (stored upper case).
- `row_id`: the affected row's primary key. With one key column it is that value; with several it is the values joined by `-`; with no primary key it is the SQLite `rowid`, or the column named `rowid` in a table that declares columns named `rowid`, `oid`, and `_rowid_`.
- `new_data`, `old_data`: a JSON object of the row's column values, each value encoded by the [Tagged Value Encoding](#tagged-value-encoding-normative). An implementation fixes the column list when it creates the trigger, so a table altered with `ADD COLUMN` needs its triggers reinstalled.
- `node_id`, `tx_id`, `hlc`: written empty, and each local write path stamps the rows that it wrote afterwards (see [08-device-sync.md](08-device-sync.md)).

For an update that changes the `rowid` of a table with no primary key, the change log must hold a `DELETE` of the old `rowid` followed by an `INSERT` of the new one.

When a `REPLACE` conflict resolution deletes a row, the change log must hold a `DELETE` for that row ahead of the change row for the write that caused the deletion. The rule applies to `INSERT OR REPLACE`, `REPLACE`, `UPDATE OR REPLACE`, and a constraint that declares `ON CONFLICT REPLACE`. SQLite fires no delete trigger for that row while `recursive_triggers` is off, which is its default, so an implementation must also install two `BEFORE` triggers, named `_sirannon_trg_{table}_insert_conflicts` and `_sirannon_trg_{table}_update_conflicts`. Before each insert, and before each update that changes the `rowid` or a column that a unique index reads, these triggers copy into `_sirannon_replaced_rows` every row that has the new row's `rowid` or its key in one of the table's unique indexes. For a unique index over an expression, the trigger computes the key from that expression. For a partial unique index, the trigger copies a row only when both rows satisfy the index's `WHERE` condition. The `AFTER` trigger of the write then logs a `DELETE` for each copied row that the write deleted, before it logs the write itself. The `AFTER DELETE` trigger deletes its row from `_sirannon_replaced_rows`, so the change log holds one `DELETE` for each deleted row on a connection that turns `recursive_triggers` on. An implementation must leave `recursive_triggers` as the caller sets it. The rule excludes a row that a user's `BEFORE` trigger inserts or updates in the same statement and that the `REPLACE` then deletes, when SQLite fires that user trigger after the two `BEFORE` triggers above, because those triggers copy the conflicting rows before that row exists.

SQLite refuses `ALTER TABLE ... DROP COLUMN` while a trigger names the column, so an implementation must drop the table's CDC triggers, run the statement, and install the triggers for the new column list inside one savepoint. A statement that fails then leaves the old triggers in place.

A migration and a rollback must keep capture on every table whose `_sirannon_trg_{table}_insert` trigger writes to the change log, whether or not the process watches that table. After each statement that changes the schema, an implementation must install the CDC triggers again on each such table whose triggers are missing or differ from the triggers for its current columns, so that every later write in the same migration reaches the change log, and it must drop the CDC triggers of each such table that no longer exists under its name. A table that the migration creates keeps no triggers until the next statement that alters or drops a table, an index, a trigger, or a view, or until the end of the migration, so that the change log leaves out the rows that the migration copies into it.

Table and column names an implementation writes into trigger SQL must match `^[a-zA-Z_][a-zA-Z0-9_]*$`, and an implementation must reject every other name.

### CDC Epoch

Each database file holds a random epoch string in `_sirannon_meta` under `cdc_epoch`, minted once and stable for the file's lifetime. It identifies the file's `seq` space, so an implementation recognises a resume cursor carried from another file as foreign and forces a resync, and it replays no unrelated row.

### Read Positions

A read position names the change-log point a read's rows already include. A reader that subscribes from that position misses no change and receives none twice. The capability is internal: a live query opens with a positioned read, and no other surface takes or returns a position.

A positioned read runs the read and reads the change log's highest `seq` in one transaction, so the rows and the position come from one snapshot. An implementation must not capture the position separately, because a write that commits between the two makes them disagree, and re-applying a change is unsafe for a table with no declared primary key.

The read opens a separate connection and closes it afterwards, whether the read succeeds or fails. One pooled reader serves several concurrent reads, so a transaction opened on it would capture their statements and end their reads on commit. A driver that opens one connection per file runs the read on the writer under the writer lock instead. Minting the epoch is a write, so a read-only database serves no positioned read. `query` and `queryOne` keep their single-statement path and open no transaction.

The position is an opaque token holding the file's epoch and the sequence:

```text
position = hex(utf8("1:" + epoch + ":" + seq))
```

A sequence means nothing in another file's sequence space, so the token carries the epoch with it. The code holding a token passes it back without reading it, so the encoding stays free to change. An implementation must refuse a token that fails to decode, carries another version, or holds a malformed epoch or sequence, and must not interpret it.

### Polling

The poll loop reads rows where `seq > lastSeq`, ordered by `seq`, up to a recommended 1000 rows per poll, and it reads only while a subscriber is active. It must read after each writer-lock hold that can have committed a write and after the driver's `watchDatabaseFile` reports a write. It must read again after a read that returned changes, leaving at least `cdcPollInterval` between the starts of two reads. When another connection can write to the file and no file watch works, the loop must read once per `cdcPollInterval` as well. The loop must schedule each read after the writer-lock hold ends, so that no read delays a commit.

An implementation must stop the loop after a bounded number of consecutive poll failures (recommended 10), and it must pass the last failure to the `onError` of every active subscription.

### Change-Log Retention

- An implementation must delete each change that is older than `cdcRetention` from every database that records changes, with or without a subscriber, in ascending `seq` order.
- An implementation must keep each change that a subscriber has yet to receive, that a [device](08-device-sync.md#device-cursors-and-retention) needs, or that [another node](03-replication.md#change-log-holds) needs, however old the change is.
- An implementation must delete changes in short transactions (recommended 10 ms) and let waiting writes commit between them.
- An implementation must leave the longer of 100 poll intervals and a sixtieth of `cdcRetention`, up to one minute, between the starts of two passes (recommended).
- A database must take `cdcRetention`, `deviceCursorRetention`, and `maxChangesHeldForDevice` each from the first of these that sets it: its `DatabaseOptions`, the registry, the [servers](05-server.md#server-configuration) of that registry, the stored server settings, and the default.
- When the server settings differ from the defaults, or a server accepts device sync, an implementation must store them in `_sirannon_meta` under `change_log_server_settings`.
- The stored value must be a JSON object that holds `cdcRetention`, `deviceCursorRetention`, and `maxChangesHeldForDevice` as strings, with `Infinity` for a window without an end, and `acceptsDeviceSync` as a boolean that stays true once any server of the database has accepted device sync.
- For one minute after a process starts its first server, an implementation must apply the longer of each stored and new window and the higher limit, where 0 is the highest limit.
- An implementation must wait one minute after it opens a database before the first pass when no option, server, or stored setting gives `cdcRetention`, or when the database holds device cursors and none of them gives both device limits.
- When such a database closes within that minute with expired changes, an implementation must store the time in `_sirannon_meta` under `change_log_unserved_since`, in milliseconds since the Unix epoch, and may delete the changes only at a close at least one hour after the stored time.
- After five consecutive failed passes, an implementation must call `onChangeLogFailure` once and pass the last error to the `onError` of every active subscription, and it must keep trying.

### Change Events and Subscriptions

```text
ChangeEvent<T> {
  type:      'insert' | 'update' | 'delete'
  table:     string
  row:       T
  oldRow?:   T
  seq:       bigint
  timestamp: number
  hlc?:      string
  origin?:   string
  rowId?:    string
  txId?:     string
  txEnd?:    boolean
}

SubscriptionBuilder {
  filter(conditions: Map<string, any>): SubscriptionBuilder
  subscribe<T>(callback: (event: ChangeEvent<T>) -> void, options?: SubscriptionOptions): Subscription
}

SubscriptionOptions {
  onError?: (error: Error) -> void
}
```

`oldRow` is present for updates and deletes. A delete carries an empty `row`, because the change log holds no row image after a delete. `timestamp` is milliseconds since the Unix epoch, so an implementation must convert the seconds `changed_at` holds. `rowId` carries the change row's `row_id` and is present on every change read from the log, so a subscriber identifies the affected row without reading a key column. When the change is stamped, `origin` carries its `node_id`, `hlc` its timestamp, and `txId` the transaction that made it. `txEnd` marks the last change of a transaction; the core subscription delivers each change as the poll reads it and leaves `txEnd` unset, while the WebSocket subscription marks it (see [05-server.md](05-server.md#transaction-boundaries)).

A subscription must not wait for what its callback returns. An error the callback throws must not stop delivery to any other subscriber, and neither must a failure of what it returns. An implementation must pass each of those to `onError` where the subscription declares one, and must drop each one otherwise. An implementation must drop an error thrown by `onError`.

An implementation must pass one `CDC_ERROR` to the `onError` of every active subscription when the [resumption rules](05-server.md#subscription-resumption) require `resync: true` for the highest sequence that it has read for those subscriptions. It must check this at two points:

- After a full copy replaces the database, it must check with the epoch of the replaced database.
- From replication feature level 6, it must check at each read of the change log, before it delivers the changes that it reads.

The implementation must hold the error until the node serves `majority` reads. It must keep each subscription open and must deliver at least every change above the sequence that is the highest assigned at the check.

A filter holds key-value pairs, and a row matches when it holds the filter's value under every key. The subscription evaluates the filter against the row before the change and against the row after it. What the subscriber receives follows from the two results:

| Before | After | Delivered |
|--------|-------|-----------|
| matches | matches | the change unchanged |
| matches | no match | a delete carrying the old row |
| no match | matches | an insert carrying the new row |
| no match | no match | nothing |

An insert has no row before the change and a delete none after, so only an update crosses the boundary; the subscription delivers an insert or a delete unchanged, or drops it. A delete built from an update carries the old row in `oldRow` and an empty `row`, and an insert built from an update carries no `oldRow`; both keep every other field of the change. A subscription carrying no filter receives every change for its table. An implementation must build a new change and must leave the polled one unaltered, because every subscriber on a table receives the same change.

---

## Live Queries

`live` returns a query result the implementation must keep current from change events. Each change updates the rows the result already holds. The read runs a second time only in the cases listed below.

```text
LiveQuery<T> {
  getState(): LiveQueryState<T>
  subscribe(listener: (update: LiveUpdate<T>) -> void): DisposeFn
  close(): async -> void
}

LiveQueryState<T> = { status: 'pending' }
  | { status: 'ready', rows: List<T>, revalidating: boolean }
  | { status: 'error', error: Error }

LiveUpdate<T> = { kind: 'rows' }
  | { kind: 'ops', ops: List<ResultOp<T>> }
  | { kind: 'revalidating' }
  | { kind: 'error' }

ResultOp<T> = { op: 'insert', index, row: T }
  | { op: 'update', index, row: T }
  | { op: 'delete', index }

LiveQueryOptions {
  rereadJitterMs?:        number  (default: 25 ms, recommended)
  maxTransactionChanges?: number  (default: 10_000, recommended)
  onError?:               (error: Error) -> void
}
```

A live query must not wait for what its listener returns. A throw from the listener must not stop delivery to any other listener, and neither must a failure of what it returns. An implementation must pass each of those to `onError` where the query declares one, and must drop each one otherwise.

`ops` carries the splices that produced the new rows, in order. `rows` follows a second read that replaced them. An implementation that maintains a separate copy of the result, such as a server serving a remote live query, applies the operations in order to hold the same rows; one that only renders the result reads `getState`.

Opening a live query must watch the statement's table, read once, and subscribe from that read's position, so that every change reaches the result exactly once. `live` on a read-only database must fail with `READ_ONLY`, because `watch` installs triggers.

Each live query owns a temporary probe table whose columns match the declared types and collations of the base table. For each transaction, the implementation must write the row before and after every change into that table, then run the `WHERE` clause of the statement and select list over those rows. Affinity, collation, and `ORDER BY` therefore match a read of the base table.

The implementation must run the read a second time in three cases: a transaction carries more changes than the result has rows, a `LIMIT` window loses a row the held rows cannot replace, or buffered changes exceed `maxTransactionChanges` or an implementation-defined byte bound. It must also run the read again when a full copy replaces the database, and when a check at a read of the change log requires a `CDC_ERROR` for [subscriptions](#change-events-and-subscriptions). `revalidating` is true for the duration of that read, and the previous rows remain readable. `rereadJitterMs` bounds a random delay before it.

A live query maintains the result of a single-table statement. `live` must fail with `CDC_ERROR` for a join, an aggregate, `GROUP BY`, `HAVING`, `DISTINCT`, a compound `SELECT`, a window function, a subquery, or `LIMIT` without `ORDER BY`.

A statement can name the `rowid` as `rowid`, `oid`, or `_rowid_` wherever the table declares no column of that name. The implementation must then give each probe row the `rowid` of its base row, which it takes from the change's `rowId` for a table with no primary key and from the `INTEGER PRIMARY KEY` column otherwise. `live` must fail with `CDC_ERROR` for such a statement on a table whose primary key is not an `INTEGER PRIMARY KEY`, because the change events of that table carry no `rowid`.

---

## System Catalogue

Sirannon keeps its internal tables under the `_sirannon_` prefix: `_sirannon_changes` (above), `_sirannon_meta` (a `key TEXT PRIMARY KEY, value TEXT NOT NULL` store), `_sirannon_migrations` (below), `_sirannon_expiry_rules` (see [Row Expiry](#row-expiry)), `_sirannon_replaced_rows` (the rows that a `REPLACE` is about to delete, described under [Triggers](#triggers)), and the replication and device-sync tables defined in [03-replication.md](03-replication.md) and [08-device-sync.md](08-device-sync.md). The meta table holds `cdc_epoch`, `node_id`, `hlc_clock`, `stamp_floor_seq`, `change_log_server_settings`, `change_log_unserved_since`, `change_log_gaps`, the device-sync cursor keys, and the replication keys. A live query adds one temporary table under the same prefix and drops it when the query closes. To check change capture for [Write Concern](03-replication.md#write-concern), a primary may add a temporary table under the same prefix and temporary triggers whose names begin with `_sirannon_trg_`.

---

## Hooks

Hooks registered on the registry apply to every database and run before database-level hooks for the same event, in registration order.

| Event | Context | When | Can deny |
|-------|---------|------|----------|
| `beforeQuery` | `{ databaseId, sql, params?, writeConcern?, readConcern? }` | Before a query | Yes |
| `afterQuery` | `{ databaseId, sql, params?, durationMs, error? }` | After a query | No |
| `beforeConnect` | `{ databaseId, path }` | Before a connection opens | Yes |
| `databaseOpen` | `{ databaseId, path }` | After a database opens | No |
| `databaseClose` | `{ databaseId, path }` | After a database closes | No |
| `beforeSubscribe` | `{ databaseId, table, filter?, identity?, deviceId? }` | Before a served subscription starts | Yes |
| `beforeSnapshot` | `{ databaseId, table, identity? }` | Before a served snapshot reads a table | Yes |
| `beforePush` | `{ databaseId, table, deviceId, identity? }` | Before a server writes a pushed device batch, once per table | Yes |

A before-hook that throws aborts the operation, and its error propagates to the caller. Query hooks fire for each statement that a `transaction` callback executes through its `Transaction`, so a `beforeQuery` hook that throws refuses that statement. An `afterQuery` context must hold in `error` the error that the caller receives when the statement fails, which for every statement of a failed `executeTransaction` is that transaction's error and for a statement of a `transaction` callback is the error that the call for that statement raises, and must omit `error` when the statement succeeds. Query and connection hooks run synchronously; a hook that returns a promise fails. A failure of an `afterQuery`, `databaseOpen`, or `databaseClose` hook, whether a throw or a returned promise, leaves the operation and the other hooks for that event unaffected, and a rejection of that promise must not surface as an unhandled rejection. A subscribe, snapshot, or push hook may return a promise, and a server must await it before it serves the request. Hooks are registered through the dedicated methods or a `HookConfig` object that accepts one function or a list per event; only `HookConfig` registers a subscribe, snapshot, or push hook. Each `on…` registrar returns a `DisposeFn` (a `() -> void`) that removes the hook, and disposing more than once changes nothing.

---

## Lifecycle Management

```text
LifecycleConfig {
  autoOpen?:   { resolver: (id) -> { path, options? } or null }
  idleTimeout?: number   (0 disables)
  maxOpen?:     number   (0 = unlimited)
}
```

When `resolve(id)` finds no registered database and a resolver is configured, the registry calls the resolver, then opens and registers any path it returns. When `idleTimeout` is above zero, a recurring check (recommended interval `min(max(floor(timeout / 2), 100), 60000)` ms) closes the databases idle past the window. When the registry reaches `maxOpen`, it evicts the least-recently-used database to make room, or the open fails with `MAX_DATABASES` where it can evict nothing.

A tenant resolver, which builds the file name from the identifier, must return a path only for an identifier that matches `^[a-z0-9][a-z0-9_-]*$` and whose file name, extension included, is at most 255 characters, and it must return null for every other identifier. The pattern excludes capital letters, because on a file system that ignores case, `Acme.db` and `acme.db` name the same file.

---

## Migrations

### Tracking Table

```sql
CREATE TABLE _sirannon_migrations (
  version    INTEGER PRIMARY KEY,
  name       TEXT NOT NULL,
  applied_at REAL NOT NULL DEFAULT (unixepoch('subsec')),
  checksum   TEXT
)
```

An implementation mirrors the highest applied `version` into `PRAGMA user_version`.

```text
AppliedMigrationRow {
  version:  number
  name:     string
  checksum: string or null
}
```

`appliedMigrations` must return one `AppliedMigrationRow` per tracking row, in ascending version order. `checksum` is null for a function migration. The server serves `up` SQL through the migration handshake only for a row holding one (see [08-device-sync.md](08-device-sync.md)).

### Migration Definition

```text
Migration {
  version:   number    (positive integer, at most 2_147_483_647)
  name:      string    (matches ^\w+$)
  up:        string or (tx: Transaction) -> async void
  down?:     string or (tx: Transaction) -> async void
  baseline?: { through: number }
  withoutForeignKeys?: boolean
}
```

The version cap is 2,147,483,647 because it mirrors to `PRAGMA user_version`, a signed 32-bit value.

A migration runs without foreign keys when `withoutForeignKeys` is true, or when its SQL holds a `PRAGMA foreign_keys` statement that sets the value `OFF`, `NO`, `FALSE`, or `0`, in any letter case and whether bare or quoted, at any position among its statements. The same test applies to `down` during a rollback. A non-boolean `withoutForeignKeys` fails with `MIGRATION_VALIDATION_ERROR`. A migration with `withoutForeignKeys: true` and a string `up` must include that pragma in its `up` SQL, because a device receives only the SQL. Validation rejects a string `up` that lacks the pragma with `MIGRATION_VALIDATION_ERROR`.

### Checksum (Normative)

A string `up` migration carries a checksum: the 64-bit FNV-1a hash of the up SQL with line endings normalised to `\n` and surrounding whitespace trimmed, rendered as 16 lowercase hexadecimal digits. A function migration has no checksum. When a migration runs, a stored checksum that differs from the recomputed value fails with `MIGRATION_CHECKSUM_MISMATCH`, and an implementation backfills a null stored checksum. The checksum is normative because the device-sync migration handshake uses it to serve and verify `up` SQL (see [08-device-sync.md](08-device-sync.md)).

### Execution

An implementation validates migrations (positive integer version within the cap, name matching `^\w+$`, no duplicate versions, non-empty SQL) and sorts them ascending, and each pending migration runs in a separate transaction that executes the `up` and inserts a tracking row with the content checksum. A failure rolls that migration back and fails with `MIGRATION_ERROR` carrying the version, or with `DATABASE_SIZE_LIMIT` when the migration reaches the [size limit](#size-limit), while every migration before it stays applied and recorded; validation failures fail with `MIGRATION_VALIDATION_ERROR` or `MIGRATION_DUPLICATE_VERSION`. A failure at commit, such as a deferred foreign key, also fails with `MIGRATION_ERROR`. An implementation retries a concurrent run once and otherwise fails with `MIGRATION_CONCURRENT`.

Before it applies any pending migration, an implementation must check the string `up` of every pending migration against the transaction and temporary object rules of [Reserved Identifiers](#reserved-identifiers), and it must fail with `FORBIDDEN_SQL` without applying any of them when one holds a `BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT`, or `RELEASE` statement or creates or drops a temporary object. A rollback must check each string `down` that it is about to run in the same way, before it runs any of them. A migration that is already applied is exempt, so that a database whose history holds such a migration goes on opening and migrating. A function migration meets these rules through the `Transaction` that it receives.

Before it applies any pending migration, an implementation must fail with `MIGRATION_VALIDATION_ERROR`, applying none of them, when the string `up` of one holds a `PRAGMA` statement on a pragma that is neither a Sirannon pragma (see [Row Expiry](#row-expiry)) nor in SQLite's `pragma_list`. On a SQLite build without `pragma_list`, the same check must accept only `foreign_keys` and the Sirannon pragmas. A rollback must check each string `down` that it is about to apply in the same way. An implementation must skip the `up` of every applied migration in this check.

For a migration that runs without foreign keys, an implementation turns foreign keys off on the writer before the migration's transaction opens, because SQLite changes the setting only outside a transaction. It runs every statement of the migration, so a `PRAGMA foreign_keys = ON` inside the migration has no effect, and it runs `PRAGMA foreign_key_check` before the commit. When that check reports a row, the migration rolls back and fails with `MIGRATION_ERROR`, naming the rows that break a foreign key. The implementation turns foreign keys back on after the transaction whatever its outcome, and it fails the migration when the writer still leaves them off.

### Baseline

A migration marked `baseline: { through }` squashes history up to `through`. `through` must be at least 1 and below the version of that migration, and no non-baseline migration may fall inside `(through, version)`. On an empty history the baseline plus every migration above `through` applies; on a history already at or above `through` an implementation skips the baseline and applies only the migrations above `through`; a history below `through` with the bridging migrations absent fails with `MIGRATION_BASELINE_GAP`.

### Registry Migrations

A registry may declare one migration set in `SirannonOptions.migrations`, so an operator hosting many databases (for example one file per tenant) rolls out schema changes without opening each file. The rollout is pull-based: each database applies the pending set the next time it opens, through a direct `open` or the lifecycle resolver.

The set is a list or a function returning a list. The registry calls the function at most once, on the first open that needs it, and caches the result. A function that throws fails that open with the error that it threw; a non-list result fails with `MIGRATION_SOURCE_INVALID`; either way the registry leaves the database unregistered, and the next open retries. `open` applies every pending migration after creating the connections and before registering the database. A migration failure closes the database, leaves it unregistered, and rethrows the migration error unchanged; any other failure of the step throws `DATABASE_OPEN_FAILED`. A read-only open skips the set, because a read-only connection cannot create the tracking table. When no set is declared, `open` runs no migration step and creates no tracking table.

### Replicated Migrations

A database opened with `replicated: true` must apply the registry set once in each primary term, after it holds coordinator primary authority and is ready, and must retry a failed application. While a replication engine is attached, `migrate` and `rollback` must run only on the primary, each in a separate transaction (see [03-replication.md](03-replication.md#replicated-migrations)).

- A call inside an active transaction, or in coordinator mode below feature level 4, must fail with `REPLICATION_ERROR`.
- A call on a replica must fail with `STALE_PRIMARY` in coordinator mode and with `TOPOLOGY_ERROR` in static mode.
- A failed migration must report `MIGRATION_ERROR` or `MIGRATION_ROLLBACK_ERROR` with its version, or `DATABASE_SIZE_LIMIT` when it reaches the [size limit](#size-limit).

### Rollback

Rollback reverses applied migrations in descending version order. With no target it reverses only the latest; with a target it reverses every version above the target. Each runs the migration's `down` in a transaction, then removes the tracking row and re-mirrors `user_version`. A missing `down` fails with `MIGRATION_NO_DOWN`. When any migration in the rollback runs without foreign keys, the whole rollback runs without them, as Execution describes, and a failed foreign key check or a failure at commit fails with `MIGRATION_ROLLBACK_ERROR`.

### File Migration Sources

An implementation should provide `migrationsFromFiles(files)`, a pure function turning a map of filename to SQL text into a sorted migration list, so an application whose bundler inlines `.sql` files can build its set without run-time filesystem access. Only the final path segment is parsed, matching `<version>_<name>.up.sql` or `<version>_<name>.down.sql`. A segment that does not match, a non-string value, empty SQL, or a version with no up file fails with `MIGRATION_VALIDATION_ERROR`; a version collision fails with `MIGRATION_DUPLICATE_VERSION`. An implementation also provides a directory loader that reads SQL from disk, and that loader rejects control characters and `..` path segments.

---

## Row Expiry

An expiry rule records which column of a table holds each row's expiry time. A sweep is one pass in which an implementation deletes the rows whose expiry time has passed.

```sql
CREATE TABLE _sirannon_expiry_rules (
  table_name  TEXT PRIMARY KEY COLLATE NOCASE,
  column_name TEXT NOT NULL,
  unit        TEXT NOT NULL CHECK (unit IN ('seconds', 'milliseconds'))
)
```

### Declaring a Rule

A migration declares and removes a rule with two Sirannon pragmas in its string `up` or `down` SQL:

```text
PRAGMA sirannon_expire_rows = '<table>(<column>, <unit>)'
PRAGMA sirannon_keep_rows   = '<table>'

table, column: match ^\w+$, compared in any ASCII letter case
unit:          seconds | milliseconds
```

- An implementation must fail validation with `MIGRATION_VALIDATION_ERROR` when a migration holds a `sirannon_` pragma with any other name, or a Sirannon pragma whose value breaks this grammar.
- When the registry has no `rowExpiry`, an implementation must apply both Sirannon pragmas without storing or deleting a rule.
- For `sirannon_expire_rows`, an implementation must store the rule in the step's transaction, in place of any earlier rule for that table.
- An implementation must fail a `sirannon_expire_rows` step unless the table and the column exist and a non-partial index of the table starts with the expiry column.
- For `sirannon_keep_rows`, an implementation must delete the table's rule in the step's transaction.
- An implementation must fail a `sirannon_keep_rows` step when the table holds no rule.
- A failed step must report `MIGRATION_ERROR` in a migration and `MIGRATION_ROLLBACK_ERROR` in a rollback.

### Rule Check

When `migrate` or `rollback` receives a set and the registry has `rowExpiry`, an implementation must replay the Sirannon pragmas in the string `up` of every applied migration that the set holds, in ascending version order. It must fail with `EXPIRY_RULE_ERROR`, before it applies or reverses any migration, when the database holds no rule for a table that the replay yields while that table and its expiry column exist.

### Schema Changes

- An implementation must move a table's rule to the new name in the transaction of an `ALTER TABLE ... RENAME TO`.
- An implementation must update the rule's column in the transaction of a `RENAME COLUMN` on the expiry column.
- An implementation must delete a table's rule in the transaction of a `DROP TABLE` on that table.
- A `DROP INDEX` on the last non-partial index that starts with a rule's expiry column must fail with `EXPIRY_RULE_ERROR`.
- A replica must follow these rules when it applies a replicated schema change.

### Sweeps

- An implementation must sweep a writable database whose registry has `rowExpiry` while that database is the primary of its replication group or belongs to no group.
- An implementation must never sweep a replica, a device, or a read-only database.
- A database that holds the replication state of a group it has joined belongs to that group, and an implementation must not sweep it until its replication engine runs as primary.
- A row has expired when its expiry value is an integer or a real number at or below the current Unix time in the rule's unit.
- A sweep must keep every row whose expiry value is NULL, TEXT, or a BLOB.
- A sweep must start within a recommended 60,000 ms of the earliest expiry time in a rule's table.
- A sweep must delete expired rows in batches of a recommended 1,000 rows, each in a separate write transaction under the writer lock.
- A sweep must take one batch from each rule's table in turn.
- A sweep must continue until every rule's table is free of expired rows.
- A primary must write each batch through its replication engine as a local transaction.
- In coordinator mode, a primary must wait until every copy in the in-sync set holds a batch before it writes the next batch.
- `open` must fail with `ROW_EXPIRY_NOT_LOADED` when a writable database holds a rule and the registry has no `rowExpiry`.

---

## Bulk Load

```text
BulkLoadOptions {
  durability?: 'off' | 'normal'  (default: 'off')
  checkpoint?: boolean           (default: true)
  executionTimeoutMs?: number    (default: no limit)
}

BulkLoadResult { rowsLoaded: number, changes: number }
```

`bulkLoad` relaxes `PRAGMA synchronous` to the chosen durability, loads the rows in one transaction, then always restores the configured durability level, on success and on failure. An invalid durability fails with `INVALID_DURABILITY`; a failure to restore after a committed load fails with `DURABILITY_RESTORE_FAILED`. After any failed restore, the writer must restore the configured level before it runs further write work, and while that restore fails, the work fails with `DURABILITY_RESTORE_FAILED` without running. Inside a `transaction` callback, `bulkLoad` fails with `BULK_LOAD_IN_TRANSACTION`. When `checkpoint` is set, WAL mode is active, and the load changed rows, a WAL checkpoint runs afterwards; it retries at most three times (recommended) and leaves the remaining pages to a later checkpoint where a reader still holds them. A database opened with `backups` runs no checkpoint here, whatever the caller set.

---

## Checkpoint

```text
CheckpointResult {
  busy:               boolean
  framesInLog:        number
  framesCheckpointed: number
  emptied:            boolean
}
```

`checkpoint` copies the write-ahead log into the database file and truncates the log. It runs a `TRUNCATE` checkpoint on the writer connection under the writer lock, so it waits for the writes in progress, and no write starts until it ends. A reader that holds part of the log can stop the checkpoint, so the implementation tries at most three times (recommended) and reports the last try. On a database without `backups`, each try must report busy at once when a reader holds the log, without waiting for the connection's busy timeout, so that a long read never holds the writer lock.

`busy` reports that a reader, or another connection that writes, stopped the checkpoint. `framesInLog` and `framesCheckpointed` carry the counts that SQLite reports, and both are zero once SQLite empties the log. When another connection holds the checkpoint lock, SQLite reports no counts, so Sirannon sets both counts to zero and `busy` to true. `emptied` is true only when the checkpoint was not busy and the log holds no frames afterwards. A database outside WAL mode and an in-memory database report an emptied log.

A read-only database fails with `READ_ONLY`. A call from inside a `transaction` callback fails with `CHECKPOINT_IN_TRANSACTION`, because SQLite checkpoints a log only outside a transaction.

On a database opened with `backups`, the backup cycle runs every checkpoint, because the cycle must capture the log frames before a checkpoint lets SQLite overwrite them. `checkpoint` then takes one turn of the cycle, as `captureBackupChanges` does, and reports the checkpoint of that turn. When that turn starts a fresh chain with a full copy, which checkpoints nothing, `checkpoint` takes one more turn. A turn that fails fails `checkpoint` with the turn's error, and where the cycle skips the turn without a checkpoint, as it does while the replication group is out of reach, `checkpoint` fails with `BACKUP_ERROR`. A node whose replication group takes its backups from another node checkpoints without a capture and reports that checkpoint.

---

## Backups

A backup copies a database while writes continue. The copy runs through SQLite's stepped backup interface on the connection that writes, because SQLite returns a copy to page one whenever any other connection writes to the source or runs a `RESTART` or `TRUNCATE` checkpoint on it. No backup operation may hold the writer lock for longer than its first step.

### Full copy to a path

`backup(destPath)` copies the database to a local file and reports what that copy moved. An implementation rejects paths containing null bytes, control characters, or `..` segments, and destinations that already exist, and it creates the parent directory recursively. A driver with no backup engine fails with `BACKUP_UNSUPPORTED`. The recommended filename is `backup-{ISO timestamp}.db` with colons and periods replaced by hyphens.

```text
BackupFileReport {
  runId:      string
  databaseId: string
  sourcePath: string
  destPath:   string
  startedAt:  number
  finishedAt: number
  durationMs: number
  pageCount:  number
  pageSize:   number
  byteLength: number
  restarts:   number
}
```

`destPath` states the path the implementation resolved, so a caller that passed a relative path reads an absolute one back.

A copy that cannot finish fails with `BACKUP_STALLED` or `BACKUP_RESTARTED` where the next section applies, and with `BACKUP_ERROR` otherwise. An implementation must remove the partial file that copy was writing, because a database missing its later pages must never stay on disk as though the copy had finished. An implementation stops waiting once the stall deadline passes, and the runtime goes on writing that file after that. SQLite offers no way to cancel a copy under way, so an implementation must remove the file only once that copy stops. An implementation must not hold the caller's call open while it waits for that.

### Restarts and stalls

An implementation compares the pages copied, which is `totalPages - remainingPages`, against the previous step's. A fall in that count is a restart, because SQLite has returned the copy to page one; a rise in both counters shows the source growing under the copy, which an implementation must count as no restart. An implementation counts restarts, stops after `restartLimit` of them, and fails with `BACKUP_RESTARTED`, naming what restarts a copy and what the operator does about it.

A copy restarted on every step reports the same pages copied at every step, so the count of restarts alone leaves it running for ever. An implementation therefore tracks the furthest the copy has reached and fails with `BACKUP_RESTARTED` after `noProgressStepLimit` steps that reach no further, which also catches a source growing faster than the copy moves it.

An implementation restarts a stall deadline on every step and fails with `BACKUP_STALLED` when no step arrives inside `stallTimeoutMs`, because a runtime whose event loop never reaches the copy's continuation holds the copy still without ending it.

### Destination

`backupTo(options)` copies the database to a destination the caller supplies. Sirannon carries no storage client, so the caller supplies three operations, and a fourth where the storage behind them can claim a name, and connects object storage or anything else that moves bytes.

```text
BackupDestination {
  writePiece(name: string, index: number, bytes: Bytes): async -> void
  writePieceIfAbsent?(name: string, index: number, bytes: Bytes): async -> boolean
  readPiece(name: string, index: number): async -> Bytes
  listPieces(name: string): async -> List<BackupPiece>
}

BackupPiece {
  index:      number
  byteLength: number
}
```

Every piece holds `pieceBytes` bytes except the last. A destination must accept pieces in any order, because SQLite writes page one last. A destination must let a second write to the same name and index replace the piece already stored, because a run resumed after an interruption repeats its last write. A destination must return from `readPiece` what the most recent `writePiece` to that name and index stored, because an implementation reads a chain record back to confirm that no other node replaced it. `writePieceIfAbsent` stores the piece only where that name and index hold none, reports whether this call stored it, and leaves a piece already stored as it is; a destination that offers it must settle two such calls arriving at once so that exactly one reports true. A destination must hold more than one name, because a chain stores its full copy, each change piece, and its chain log under a separate name. A run whose destination refuses an operation fails with `BACKUP_DESTINATION_ERROR`, naming the piece and the name it belongs to. A destination call that has not returned inside `destinationTimeoutMs` fails with the same code, because a pending destination call resets the stall deadline.

An implementation writes each piece at `index * pieceBytes`, so a gap SQLite leaves unwritten reads back as zeros and every later byte stays at the offset that SQLite wrote it to. An implementation checks the pieces it finds against the run report that wrote them, and fails with `BACKUP_DESTINATION_ERROR` on a missing index, on a piece beyond the run's `pieceCount`, on a byte total other than `bytesWritten`, and on a fingerprint other than the one recorded, because a name reused by a later, smaller run leaves the earlier run's trailing pieces in place.

```text
BackupToDestinationOptions {
  destination:           BackupDestination
  name?:                 string  (default: backup-{ISO timestamp}.db)
  chainId?:              string  (default: an identifier the run mints)
  pieceBytes?:           number  (default: 16 MiB, recommended)
  pagesPerStep?:         number  (default: 256, recommended)
  restartLimit?:         number  (default: 3, recommended)
  stallTimeoutMs?:       number  (default: 30000, recommended)
  destinationTimeoutMs?: number  (default: 600000, recommended)
  noProgressStepLimit?:  number  (default: 256, recommended)
  stagingDir?:           string  (default: the host temporary directory)
  fingerprint?:          boolean (default: true)
  onProgress?:           (progress: BackupProgress) -> void
}
```

An implementation that cannot deliver the copy to the destination as SQLite writes it takes the staged route, which writes one local file and sends that file on in pieces. The staged route needs local disk equal to the backup, and the capability report states that requirement. The journal SQLite opens beside a copy stays with the implementation that writes it and reaches no destination, so every run reports one name.

### Reports

An implementation calls `onProgress` at step resolution while the copy runs, and once per piece while it sends the pieces.

```text
BackupProgress {
  runId:          string
  phase:          'copy' | 'transfer'
  totalPages:     number
  remainingPages: number
  restarts:       number
  piecesWritten:  number
  bytesWritten:   number
}

BackupRunReport {
  runId:           string
  databaseId:      string
  sourcePath:      string
  kind:            'full' | 'change'
  chainId:         string
  route:           'staged' | 'streamed'
  destinationName: string
  startedAt:       number
  finishedAt:      number
  capturedAt?:     number                  -- the newest commit in a full copy of a stored database
  durationMs:      number
  copyMs:          number
  transferMs:      number
  pageCount:       number
  pageSize:        number
  bytesWritten:    number
  pieceCount:      number
  pieceBytes:      number
  restarts:        number
  position?:       BackupChainPosition
  logPosition?:    BackupLogPosition
  fingerprint?:    string
}

BackupLogPosition {
  logSequence: number
  salt1:       number
  salt2:       number
  lastFrame:   number
}
```

The fingerprint is the SHA-256 of what the run wrote. A caller turns it off where the read it costs is worth more than the check.

`chainId` names the chain this run writes into. A full copy starts a chain, which every change piece after it extends. A change capture reports `kind: 'change'`, sets `position` to the frames it took, and counts those frames in `pageCount`. A full copy states no `position`.

A full copy sets `logPosition` to how far the write-ahead log had reached when that copy finished. A database keeping no such log states none. An implementation reads the log once the copy has moved every page, so a writer that commits between those two steps would add a frame which `logPosition` names and which the copy does not hold.

SQLite stamps a fresh pair of salts on the log at every restart, and a checkpoint that empties the log restarts it. The checkpoint cycle in the section below checkpoints after each capture, and no checkpoint falls between a full copy and the first change piece extending its chain, so those two state the same salts. A change piece states later salts than the piece before it whenever the checkpoint between the two emptied the log. A reader can hold a checkpoint off, which leaves the log on the run it was already on, so two consecutive change pieces may state the same salts.

### Change capture

A database opened with `backups` captures its write-ahead log on an interval, then checkpoints it. Those backups form a chain: one full copy, then one change piece per capture.

```text
BackupCycleOptions {
  destination:            BackupDestination
  intervalMs?:            number  (default: 60000, recommended)
  fullCopyIntervalMs?:    number  (default: 86400000, recommended)
  chainName?:             string  (default: sirannon-backup-chain)
  namePrefix?:            string  (default: sirannon-backup)
  pieceBytes?:            number  (default: 16 MiB, recommended)
  fingerprint?:           boolean (default: true)
  stagingDir?:            string  (default: a directory beside the database file)
  replicationGroup?:      BackupGroupSource (default: none)
  preferredNode?:         BackupNodePreference (default: 'replica')
  maxUncapturedLogBytes?: number  (default: unbounded)
  pagesPerStep?:          number
  restartLimit?:          number
  stallTimeoutMs?:        number
  destinationTimeoutMs?:  number
  noProgressStepLimit?:   number
  onRun?:                 (report: BackupRunReport) -> void
  onProgress?:            (progress: BackupProgress) -> void
  onSkip?:                (skip: BackupSkip) -> void
  onError?:               (error) -> void
}
```

Such a database opens its writer with `walAutoCheckpoint` at zero. An in-memory database and one outside WAL mode both fail with `BACKUP_UNSUPPORTED`.

Each turn of the cycle runs in this order:

1. Send any capture still waiting.
2. Under the writer lock, stage the log frames written since the previous capture.
3. Checkpoint the log under that same lock.
4. Send the staged capture and append its chain record.

A capture that fails stops the checkpoint behind it. A staged capture reaches the destination before the next capture runs. The first turn after a chain passes `fullCopyIntervalMs` starts a fresh chain.

An implementation reads the list of chains once for each chain it holds, before the first record it appends to that chain and including a chain it started itself, because another node's write can replace the record that lists one. Where that list names the chain no longer, the implementation discards it, reports `BACKUP_CHAIN_BROKEN` to `onError`, and starts a fresh chain with a full copy on the next turn.

The first capture of a chain starts at frame one and carries the log header. Pieces covering one run of the log hold contiguous frames, so they concatenate into a log SQLite recovers from.

Every capture compares the log's salts against the ones the chain last recorded. Where they differ and the implementation ran no checkpoint, the capture fails with `BACKUP_LOG_REWOUND` and the implementation starts a fresh chain.

A database opening onto a chain a previous run left behind takes an ordinary turn at once, so the frames written while it was down reach the destination ahead of the first interval.

A database captures its log a final time during close, after its writes drain and before its pool closes.

### Preferred backup node

Every node of a replication group carries the same `BackupCycleOptions`. An implementation resolves the preferred backup node at the start of each turn, and only the node it resolves to copies anything.

```text
BackupNodePreference = 'replica' or 'primary' or { nodeId: string }

BackupGroupSource {
  nodeId:           string
  readMembership(): async -> BackupGroupMembership
}

BackupGroupMembership {
  primaryNodeId: string or null
  nodeIds:       List<string>
  primaryTerm?:  number
}

BackupSkip {
  reason:              'not-preferred' or 'group-unavailable' or 'previous-run-active'
  message:             string
  nodeId?:             string
  preferredNodeId?:    string
  uncapturedLogBytes?: number
}
```

An implementation runs every turn where the options carry no `replicationGroup`.

`'replica'` resolves to the lowest eligible node identifier other than the primary, and to the primary where the group offers no other eligible node. `'primary'` resolves to the node the group names primary where that node is eligible, and to no node otherwise. An object resolves to the identifier it carries where `readMembership` reports that node eligible, and to no node otherwise.

`readMembership` reports the node the group names primary and the nodes eligible to take the backup. A source backed by a cluster coordinator reports as eligible only the nodes in the group's in-sync set that hold a live session and that the group records as neither draining, repairing, nor faulted (see [09-failover.md](09-failover.md#replication-group-and-node-identity)). A source backed by a cluster coordinator must report the group's `primaryTerm`.

An implementation must give each full copy the `term` that `readMembership` reported as `primaryTerm` at the start of the turn in which the implementation took that copy. Where `readMembership` reports a `primaryTerm` above the `term` of the chain that the node holds, the implementation must start a fresh chain with a full copy. An implementation must treat a chain without a `term` as term zero.

On a node other than the preferred one, an implementation sends any staged capture, deletes its cycle state, checkpoints the log, and reports a skip of `'not-preferred'`. Where the destination refuses that capture, the implementation keeps the chain, the staged capture, and the log, and stands down on a later turn. A chain continues on the node that started it and on no other, so the next turn on a node holding no cycle state starts a fresh chain with a full copy.

Where `readMembership` fails, an implementation captures nothing, checkpoints nothing, and reports a skip of `'group-unavailable'`. Where a scheduled turn falls due while the previous turn runs, an implementation reports a skip of `'previous-run-active'` and takes no other action. An implementation passes every one of those skips to `onSkip`, each carrying the size of the write-ahead log at the moment it skipped, so an operator sees a held log grow before `maxUncapturedLogBytes` ends the chain.

An implementation whose options carry a `replicationGroup` and whose destination offers no `writePieceIfAbsent` reports `BACKUP_DESTINATION_ERROR` to `onError` as the cycle starts, because that is the one arrangement where two nodes starting a chain at the same moment lose one between them.

`maxUncapturedLogBytes` bounds the write-ahead log across turns that capture nothing. Past that figure an implementation empties the log, drops any staged capture the destination still refuses, and reports `BACKUP_CHAIN_BROKEN` to `onError`. The writes that log held reach no backup, and the next turn that runs starts a fresh chain with a full copy. An absent value leaves the log unbounded and the chain whole.

### Chain records

An implementation stores the chain at the destination, never inside the database, and never changes a record it has stored.

```text
BackupChainPosition {
  logSequence: number
  salt1:       number
  salt2:       number
  firstFrame:  number
  lastFrame:   number
}

BackupChainBase {
  kind:         'full'
  chainId:      string
  name:         string
  runId:        string
  finishedAt:   number
  pieceCount:   number
  pieceBytes:   number
  bytesWritten: number
  fingerprint?: string
  keyId?:       string
  term?:        number
}

BackupChainChange {
  kind:         'change'
  chainId:      string
  name:         string
  runId:        string
  sequence:     number
  position:     BackupChainPosition
  capturedAt:   number
  frameCount:   number
  pieceCount:   number
  pieceBytes:   number
  bytesWritten: number
  checkpointed: boolean
  fingerprint?: string
  keyId?:       string
}

BackupChainRecord = BackupChainBase or BackupChainChange

BackupChain {
  chainId:          string
  startedAt:        number
  previousChainId?: string
  base?:            BackupChainBase
  changes:          List<BackupChainChange>
}
```

The list of chains holds one record per chain under `chainName`, oldest at index zero. Each chain stores its records under `{chainName}.{chainId}`, its full copy at index zero and each change piece at its `sequence`. A full copy's record reaches the destination before its chain joins the list. An implementation appends a chain to that list past the highest index the destination lists. Where the destination offers `writePieceIfAbsent`, the implementation claims that index through it and moves to the next index wherever the claim reports false. Otherwise it writes the record, reads it back, and appends again at the next index where it finds another chain, which loses a chain where the other node's write arrives between those two calls.

An implementation records the place its chain took in that list and reads that one record to check the chain, which costs a destination a single read however many chains it holds. Where it finds anything else stored there, it reads the whole list again.

`backupChain` returns the chains newest first, each listing its records oldest first. A chain whose full copy the destination no longer holds carries no `base`.

### Restore selection

```text
BackupRestorePlan {
  chainId:    string
  base:       BackupChainBase
  changes:    List<BackupChainChange>
  restoresTo: number
}

BackupSafeToDeleteOptions {
  restorableFrom?: number
}
```

`backupRestorePlan(moment)` must select the full copy with the highest `term` among those finished at or before `moment`, then every change piece of that chain captured at or before `moment`, in `sequence` order. Where several of those full copies share that `term`, it must select the chain with the newest record at or before `moment`, by the full copy's `finishedAt` and each change piece's `capturedAt`, because two nodes of a group can each start a chain while the backups move from one node to the other. Where the change pieces of that chain at or before `moment` have a gap in `sequence`, it must select the next chain of the same `term` without a gap, provided that the full copy of that chain has a later `finishedAt` than the full copy of each chain with a newer record. Otherwise the plan must fail, because an older full copy can lack writes that the broken chain holds. `backupRestorePlan` must rank a full copy without a `term` below every full copy with one. `restoresTo` is the last selected piece's `capturedAt`, or the full copy's `finishedAt` where the plan selects none. A moment no full copy reaches, and a gap in the selected sequence, both fail with `BACKUP_CHAIN_BROKEN` naming the missing piece.

`backupPiecesSafeToDelete(options?)` reports every record of a chain whose full copy is absent, and every change piece after a gap. Given `restorableFrom`, it also reports every record of a chain whose `term` is below that of the chain that `backupRestorePlan(restorableFrom)` selects, and every record of another chain of the same `term` whose newest record is at or before `restoresTo` in that plan. Where the selected chain has a gap in `sequence`, `backupPiecesSafeToDelete` must keep each chain of the same `term` that has no gap at or before `restorableFrom` and whose full copy has a later `finishedAt`, because `backupRestorePlan` can select that chain for a later moment. It deletes nothing.

### Restore as a new database

- With `asNewDatabase`, `restoreBackup` must remove from the rebuilt file every table and trigger whose name starts with `_sirannon`, apart from `_sirannon_meta` and `_sirannon_migrations`, before it renames the file onto the destination.
- In the same transaction, `restoreBackup` must delete every `_sirannon_meta` entry apart from `encryption_key_id` and `encryption_changed_at`.
- `restoreBackup` must keep every application table, row, index, view, and trigger, and every row of `_sirannon_migrations`.
- When frames remain in the log after the checkpoint that follows that transaction, `restoreBackup` must fail with `BACKUP_ERROR` and leave the destination as it was.

### Cycle status

`backupStatus()` states what the cycle is doing and what its recent turns produced. A database opened without `backups` fails with `BACKUP_UNSUPPORTED`.

```text
BackupCycleStatus {
  running:    boolean
  chainId?:   string
  progress?:  BackupProgress
  lastRun?:   BackupRunReport
  lastSkip?:  BackupSkip
  lastError?: BackupCycleError
}

BackupCycleError {
  code:       string
  message:    string
  at:         number
  durationMs: number
  chainId?:   string
  progress?:  BackupProgress
}
```

`running` is true from the start of a turn to its end. `progress` states the counters of the turn under way, and is absent between turns. `lastRun`, `lastSkip`, and `lastError` each state the most recent of their kind, and each outlives the turn that produced it. An implementation calls `onProgress` with the same counters at step resolution, during a full copy and during a change transfer.

`lastError` states the failure alongside what the turn was doing when that failure arrived. `durationMs` counts from the start of the turn to the failure. `chainId` names the chain that turn was extending. Where a log restarted, `chainId` names the chain the restart broke, and not the chain that replaced it. `progress` states how far the run had reached, and a turn that failed before its copy began states no progress at all.

An implementation passes each failure of a turn to `onError` exactly once. A step that reports a failure also raises it, so the code that started the turn receives that same failure a second time. An implementation must therefore recognise the failures it has already passed on. Where a log has restarted and the replacement chain also fails to start, an implementation passes both failures to `onError` and records the second of them. It records that second failure against the chain the restart broke, because by then it holds no chain and an operator has to know which one they have lost. An implementation that empties a write-ahead log grown past `maxUncapturedLogBytes` records that loss over whatever else the turn recorded, because an operator must hear that writes reached no backup before hearing what stopped the turn.

### Verifying a stored backup

`verifyBackup(name)` reads one stored backup back out of the destination and compares it against the chain record that names it.

```text
BackupVerifyResult {
  name:         string
  chainId:      string
  kind:         'full' | 'change'
  pieceCount:   number
  bytesRead:    number
  fingerprint?: string
}
```

An implementation lists the pieces stored under `name`, fetches them in index order, and keeps one piece in memory at a time. A name no chain record states fails with `BACKUP_CHAIN_BROKEN`. A missing piece, a piece past the recorded count, a byte count differing from the recorded one, and a fingerprint differing from the recorded one each fail with `BACKUP_DESTINATION_ERROR`. Where the backup recorded no fingerprint, the result states none, and the piece listing and the byte count are the whole check.

### Chain location

`backupLocation()` states where one database's backups are stored, so a restore of that database reads the same chain. A database opened without `backups`, which includes every read-only database, fails with `BACKUP_UNSUPPORTED`. `destinationTimeoutMs` states the deadline the operator opened that database with, so a restore applies the same deadline to that destination.

```text
BackupChainLocation {
  destination:           BackupDestination
  chainName:             string
  stagingDir:            string
  destinationTimeoutMs?: number
}
```

### Capability report

`backupCapabilities()` states which backup operations the runtime supports, so a caller learns before a run begins.

```text
BackupCapabilities {
  fullCopy:          boolean
  streamedCopy:      boolean
  stagedCopy:        boolean
  localDiskRequired: 'none' | 'equal-to-backup'
  schedule:          boolean
}
```

A runtime that can deliver only a whole database reports `fullCopy: false`, a runtime taking the staged route reports `localDiskRequired: 'equal-to-backup'`, and `schedule` follows `fullCopy`, because a scheduled run makes a full copy.

### Schedule

```text
BackupScheduleOptions {
  cron:               string
  destDir:            string
  maxFiles?:          number   (default: 5, recommended)
  timezone?:          string   (IANA name; default: host time zone)
  onBackup?:          (report: BackupFileReport) -> void or async -> void
  onBackupTimeoutMs?: number   (default: 600000, recommended)
  onError?:           (error) -> void
}
```

`scheduleBackup` runs on the cron schedule, backs up into `destDir`, and rotates files matching `backup-*.db` beyond `maxFiles` by modification time. The report names the database and the file the copies come from, and an implementation states whichever of the two the caller named. Where the caller names no source file, an implementation reads the file the connection has open, and it fails with `BACKUP_ERROR` where the connection has none. Where the caller names no database, an implementation takes that name from the source file. An implementation evaluates the cron expression in `timezone` where the caller supplies one, and in the host zone otherwise. The scheduler checks the time on a recurring tick and backfills nothing, so it skips a scheduled time that passes while the host sleeps or the clock jumps forward, and a backward clock step repeats nothing until real time passes the last completed backup. Across a daylight-saving forward transition the scheduler skips the missing hour, and across a backward transition it runs a time in the repeated hour once.

An implementation calls `onBackup` after every copy the schedule finishes, passing the report `backup` returns, so that a caller learns which file to move somewhere durable without watching the directory. Where `onBackup` returns something the host can wait on, an implementation waits for it to finish before it rotates the files and before it takes the next copy, which holds rotation off a file the caller is still reading. An implementation rotates the files whether that call succeeded or failed, and it passes both a failed call and a failed rotation to `onError`, alongside the copies that fail. An implementation reports the copy that finished even where the rotation after it fails.

An implementation stops waiting on `onBackup` after `onBackupTimeoutMs` and reports the timeout through `onError`, because a caller waiting on a connection that never answers would otherwise hold the schedule still for good. The call itself continues, and an implementation counts that copy among the files it may delete from that point on. A deadline of zero leaves the wait unbounded. A deadline that is negative, is not a number, or is longer than the host's timer can hold fails with `BACKUP_ERROR`.

---

## Extensions

`loadExtension(extensionPath)` loads a compiled SQLite extension into a database under the writer lock. A load that cannot complete fails with `EXTENSION_ERROR`.

The call proceeds in this order:

1. Reject an empty path, a path holding a null byte or a control character, and a path holding a `..` segment.
2. Reject the call when any connection exposes no `loadExtension`.
3. Reject the call when the driver reports `extensions: true` and supplies no `resolveExtensionPath`.
4. Resolve the path through `resolveExtensionPath` where the driver supplies one.
5. Reject a relative path from that resolver.
6. Call `loadExtension` on each connection with the resolved path, never the SQL `load_extension` function.

A driver reporting `extensions: false` refuses at step 6, and the message must state which runtime cannot load an extension. A missing file and a runtime that cannot load an extension must produce different messages.

The load must apply to the writer, every reader, and every further connection the database has open. A connection the database opens afterwards must load every extension already loaded. A writer worker that restarts must load them onto its new connection. Loading and opening must not interleave.

SQLite cannot unload an extension, so a load that fails part-way leaves it on the connections loaded before the failure.

---

## Encryption

A database opened with `encryption` keeps every page of its file, its log, and every backup that it writes as ciphertext under one 32-byte key.

```text
EncryptionOptions { key: () -> async EncryptionKey }

EncryptionKey = Bytes or { key: Bytes, id?: string }

EncryptionChange { key: (() -> async EncryptionKey) or null }

EncryptionStatus {
  encrypted:      boolean
  cipher?:        'aegis-256' | 'sqlcipher-4'
  cipherVersion?: string
  keyId?:         string
  changedAt?:     number
  change:         EncryptionChangeStatus
}

EncryptionChangeStatus {
  state:       'idle' | 'copying' | 'catching-up' | 'swapping' | 'done' | 'failed'
  target?:     'encrypted' | 'plaintext'
  startedAt?:  number
  finishedAt?: number
  rowsCopied?: number
  rounds?:     number
  error?:      { code: string, message: string }
  reopenError?: { code: string, message: string }
}
```

Core must call `key` each time it opens the database's connections, which covers the open itself, a restarted writer worker, and the reopen after a restore, a key change, or a compaction, and must drop the returned bytes once those connections are open. Core must send the bytes to a writer worker once, through the worker's message port. A key that is not exactly 32 bytes, including a string, must fail the open with `INVALID_ENCRYPTION_KEY`, and a `key` function that throws or rejects must fail it with `ENCRYPTION_KEY_UNAVAILABLE`, carrying that failure as its cause. A database whose driver reports `encryption` false must fail an open that sets `encryption` with `ENCRYPTION_UNSUPPORTED`.

Every full copy, change piece, and streamed copy of an encrypted database must hold ciphertext under the database's key, and a restore must rebuild the file under the key that the database was opened with. Every chain record must store the `keyId` of the key its pieces hold ciphertext under, where the key carried one. A restore must open the assembled file with the current key and fail with `ENCRYPTION_KEY_REJECTED` when that key fails, stating the chain's `keyId` where the record carries one.

`encryptionStatus` reports whether the file is encrypted, the scheme that the file is encrypted under, the engine's cipher version, the `id` that came with the current key, the time of the last finished change, and the current or last key change. Core must store `keyId` and `changedAt` inside the database. No status, error, log line, or metric may contain a key.

### Key Changes

`changeEncryption` encrypts a plaintext database, changes the key of an encrypted one, or, with `key` null, removes encryption. It resolves with the status once the change ends, and `encryptionStatus` reports its progress while it runs. The change must copy a snapshot of the database to a new file under the target key, apply the writes committed since that snapshot in rounds, hold writes only for the last round, and then replace the file. Reads and writes proceed until that last round.

The new file must hold every row, rowid, and change-log entry that the original holds. No trigger may run on the new file while the change applies writes to it, and the new file must carry every trigger of the original before the replacement. A schema change during the copy, and a write that the change cannot apply exactly, must stop the change with `ENCRYPTION_CHANGE_ABORTED`, delete the new file, and leave the database as it was. A second change while one runs must fail with `ENCRYPTION_CHANGE_IN_PROGRESS`, and a read-only database must fail `changeEncryption` with `READ_ONLY`. A database with a running replication engine registered must fail `changeEncryption` with `REPLICATION_ACTIVE` before it touches any file, because the engine's writer connection would stay on the replaced file.

The replacement must hold writes, apply the last round, record in the marker that the replacement has begun, close every connection, checkpoint the log with truncation, delete the old log and shared-memory files, put the new file in place of the old one, write to the marker again so that those deletes and that rename reach the disk, and reopen, in that order. Where the file system replaces a file in one rename, core must use that rename; where it cannot, core must delete the old file and then rename the new file. Until the new file is in place, the old key must open the database; after it, the new key must. After the reopen, core must use the change's `key` for every later connection of that open, and the next backup turn must start a new chain with a full copy, because the earlier chain holds ciphertext under the earlier key.

Once the new file is in place, the change has taken effect. A failure after that point, including a key function that fails on the reopen or an extension that fails to load into a reopened connection, must report `done` with `reopenError`, must leave the change's `key` as the key for every later connection of that open, and must never report `failed`, because an operator who reads `failed` can discard the only key that opens the file.

Once the new file exists, core must create a marker beside the database. The marker is a plaintext SQLite database in rollback-journal mode with `synchronous = FULL`, and it holds the new file's first 16 bytes and whether the replacement has begun. SQLite's Unix file layer syncs the directory when it first syncs a new rollback journal, so each write to the marker makes the earlier renames and deletes in that directory durable, and core needs no file sync from the driver. Core must delete the marker after the reopen.

An open that finds a marker must decide what to do from which files exist, and must never open the database file, its log, or its shared-memory file outside SQLite, because on a POSIX system closing any descriptor on a file releases every lock that the process holds on that file. A key change must delete the marker before it deletes a new file that it no longer needs, so that while the marker holds a record, the new file is missing only after the rename has put it in place. The marker must set its `user_version` to the format number 1, which records that delete order. When the marker holds no complete record, when the database file and the new file both exist, or when the marker records that the replacement never began, the original stands. When the database file exists, the new file is missing, and a marker with format number 1 records that the replacement began, the new file replaced the original. When the database file is missing, the marker records that the replacement began, and the new file's first 16 bytes match the marker, the open must rename the new file into place. When the database file is missing in any other case, the open must fail with `DATABASE_OPEN_FAILED` and leave every file as it is. After any of these steps except the failure, the open must delete the marker and then any new file that the change left behind. When the key then fails, the open must fail with `ENCRYPTION_KEY_REJECTED`, stating whether the file needs the key from before the change or the key from after it. A marker with a format number below 1 can come from a key change that deleted the new file before the marker, so when such a marker records that the replacement began and the new file is missing, the error must state that the file needs either the key from before the change or the key from after it.

---

## Compaction

```text
CompactionResult {
  bytesBefore: number
  bytesAfter:  number
}
```

`compact` replaces the database file with a copy that leaves out the file's free pages, and resolves once the replacement ends. `bytesBefore` is the database's page count multiplied by its page size when the copy starts, and `bytesAfter` is the same product for the new file after the replacement.

A compaction must follow every rule of [Key Changes](#key-changes), with the database's current key as the target key, or with no key for a plaintext database, and these rules replace the key change's rules on its status, its errors, and its outcome:

- `compact` must fail with `READ_ONLY` on a read-only database.
- `compact` must fail with `REPLICATION_ACTIVE` before it touches any file while a replication engine is active, except on the [current primary at feature level 6 or higher](09-failover.md#live-compaction).
- `compact` must fail with `COMPACTION_UNSUPPORTED` on an in-memory database, on a database opened by a URI path, and on a driver that cannot replace the database file.
- `compact` must fail with `COMPACTION_IN_PROGRESS` while a compaction runs, and with `ENCRYPTION_CHANGE_IN_PROGRESS` while a key change runs.
- `changeEncryption` must fail with `COMPACTION_IN_PROGRESS` while a compaction runs.
- A compaction must fail with `COMPACTION_ABORTED` wherever a key change stops with `ENCRYPTION_CHANGE_ABORTED`.
- `compact` must reject with a failure that follows the replacement, including a failure on the reopen, and must leave the new file in place.

---

## Metrics

```text
MetricsConfig {
  onQueryComplete?:   (metrics: QueryMetrics) -> void
  onConnectionOpen?:  (metrics: ConnectionMetrics) -> void
  onConnectionClose?: (metrics: ConnectionMetrics) -> void
  onChangeLogFailure?: (metrics: ChangeLogFailureMetrics) -> void
}

QueryMetrics {
  databaseId:    string
  sql:           string
  durationMs:    number
  rowsReturned?: number
  changes?:      number
  rowsRead?:     number
  rowsWritten?:  number
  source?:       'live'
  error?:        boolean
}

ConnectionMetrics  { databaseId: string, path: string, readerCount: number, event: 'open' | 'close' }

ChangeLogFailureMetrics { databaseId: string, error: Error }
```

Metrics callbacks are optional and configured only when `metrics` is supplied. `onConnectionClose` reports `readerCount` as 0. An error thrown by a metrics callback must not affect database operations. An implementation must call `onChangeLogFailure` as [Change-Log Retention](#change-log-retention) requires, and again only after a pass has succeeded in between.

An implementation must set `rowsReturned` to the number of rows that each successful read returns, `changes` to the number of rows that each successful write changes, and, when the driver reports `rowCounts`, `rowsRead` and `rowsWritten` on every statement, failed or not.

An implementation must report each statement exactly once. When a statement fails with `WRITER_WORKER_TIMEOUT`, an implementation must hold its report until the writer answers, then report it with `error` set to `true` and the row counts that the writer returns, and `durationMs` measured up to that answer. When the writer exits, crashes, or closes before it answers, an implementation must report the statement without `rowsRead` and `rowsWritten`.

An implementation must report every read that a live query performs, including each second read and each probe, through `onQueryComplete` with `source` set to `'live'` and `sql` set to the live query's SQL, and must leave `source` unset on every other statement.

### Row Counts

A driver reporting `rowCounts` must keep both counts exact up to 2^53 - 1 over each statement's whole execution:

- The driver must count one row read for each range seek, rowid lookup, move to the first or last row, and step to the next or previous row on a table or an index, for each step of a virtual table's cursor, and for each entry that SQLite counts to answer a `count(*)`.
- The driver must count no row read for an equality seek on an index that finds no match, a uniqueness or membership probe on an index, or the table lookup that follows an index match.
- The driver must count one row written for each row that the statement inserts into, updates in, or deletes from a table, for each entry that it inserts into an index, and for each row that a virtual table's update changes, excluding SQLite's ephemeral tables and indexes.
- Both counts must include the work of every trigger that the statement fires, foreign-key actions included, except a trigger whose name begins with `_sirannon_trg_`.
