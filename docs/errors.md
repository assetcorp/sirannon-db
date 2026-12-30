# Errors

Every error extends `SirannonError` with a machine-readable `code`. Match on the code, because the message is for people to read and can change between releases.

```ts
import { QueryError } from '@delali/sirannon-db'

try {
  await db.execute('INSERT INTO users (id) VALUES (?)', [1])
} catch (err) {
  if (err instanceof QueryError) console.error(`SQL failed [${err.code}]: ${err.message}`, err.sql)
}
```

Some errors include extra fields: `sql` on `QUERY_ERROR`, `table` and `rowId` on `CONFLICT_ERROR`, `version` on a migration error, `limit` and `retryAfterMs` on `WRITE_OVERLOADED`, `requestId` on `SYNC_ERROR`, and `serverVersion` on `MIGRATION_REQUIRED` and `SCHEMA_AHEAD`.

Over the network, an HTTP response and a WebSocket error message use the same shape:

```json
{ "error": { "code": "ERROR_CODE", "message": "Human-readable description", "details": {} } }
```

The server leaves its file paths out of every reply. For `DATABASE_OPEN_FAILED`, `EXTENSION_ERROR`, `ROW_COUNTS_UNSUPPORTED`, `EXECUTION_TIMEOUT_UNSUPPORTED`, the `*_DEPENDENCY_MISSING` codes, and every code in the encryption and object storage tables below, a client receives a fixed message for the code and no `details`, while the error that Sirannon raises on the server contains the full message, including the path of the database file, the extension, or the SQLite build. A client also receives a fixed message and no `details` for `EXECUTION_TIMEOUT`, because SQLite words that error differently depending on where it stopped the statement.

## Core engine

| Error | Code | When |
| --- | --- | --- |
| `DatabaseNotFoundError` | `DATABASE_NOT_FOUND` | The registry has no database with that ID and cannot resolve one |
| `DatabaseAlreadyExistsError` | `DATABASE_ALREADY_EXISTS` | A caller registers an ID that is already in use |
| - | `DATABASE_CLOSED` | A caller uses a closed database |
| - | `DATABASE_OPEN_FAILED` | Sirannon cannot open a database |
| `ReadOnlyError` | `READ_ONLY` | A caller writes to a read-only database or calls `live` on one |
| `QueryError` | `QUERY_ERROR` | SQLite fails to prepare or execute a statement |
| - | `INVALID_READ_LIMIT` | A caller passes `queryWithColumns` a `maxRows` or `maxBytes` other than a whole number from 0 to 2^53-1 |
| - | `COLUMN_DETAILS_UNSUPPORTED` | A caller calls `queryWithColumns` on a driver whose `columnDetails` capability is `false`. On Bun, a caller also receives this code for a read that sets `maxRows` or `maxBytes` and returns two columns of the same name |
| `ForbiddenSqlError` | `FORBIDDEN_SQL` | A statement does one of these: it refers to a `_sirannon` table, whether bare, in double quotes, backticks, or square brackets, or as a single-quoted string where SQLite reads a table name, such as `FROM '_sirannon_meta'`; it modifies the `sqlite_` catalogue; it uses `ATTACH`, `DETACH`, or `VACUUM INTO`; it uses the `writable_schema`, `temp_store_directory`, `data_store_directory`, or `wal_checkpoint` pragma; it uses a `sirannon_` pragma outside the SQL of a migration; it opens, ends, or marks a transaction with `BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT`, or `RELEASE`; or it creates or drops a temporary table, view, index, or trigger. A `VACUUM` without `INTO` fails too while change data capture watches a table without a primary key, because `VACUUM` can change the rowids that identify that table's rows. Call `checkpoint()` on the database in place of `PRAGMA wal_checkpoint`, `compact()` in place of that `VACUUM`, and `transaction()` or `executeTransaction()` in place of `BEGIN` and `COMMIT` |
| `TransactionError` | `TRANSACTION_ERROR` | SQLite refuses to commit a transaction whose statements all succeed, such as on a deferred foreign key, or a statement fails in a way that makes SQLite roll the whole transaction back, such as an `OR ROLLBACK` conflict, after which every later statement of that transaction and its commit fail with this code |
| - | `TRANSACTION_CLOSED` | A caller uses the `Transaction` handle from a `transaction` callback after that callback returns or throws |
| - | `WRITER_HELD_BY_CALLBACK` | On the wa-sqlite or Expo driver, a caller reads, writes, migrates, backs up, or calls `watch` or `live` through the database while a `transaction` callback holds the writer; make the callback's reads and writes through its `Transaction` handle |
| `HookDeniedError` | `HOOK_DENIED` | A before-hook throws to refuse the operation |
| `RequestDeniedError` | the code you supply | Your `authenticate` hook throws it to refuse a request with a status and code that you choose |
| `CDCError` | `CDC_ERROR` | Change data capture fails, Sirannon cannot maintain a live query for the statement, or a subscriber on a replica has to read its table again |
| `BackupError` | `BACKUP_ERROR` | A backup fails |
| - | `BACKUP_UNSUPPORTED` | The driver has no backup engine, or the database has no write-ahead log to capture |
| - | `BACKUP_RESTARTED` | Writes from another connection restart the copy from page one more often than the limit allows |
| - | `BACKUP_STALLED` | The copy moves no pages within the stall deadline |
| - | `BACKUP_DESTINATION_ERROR` | Your destination fails to store a piece, or returns pieces that do not match the backup that wrote them |
| - | `BACKUP_LOG_REWOUND` | SQLite restarts the log before the capture copies it, so no backup contains those writes |
| - | `BACKUP_CHAIN_BROKEN` | No full copy is as old as the moment that you request, a piece that the chain needs is missing, or no chain record has the name that you ask to check |
| - | `BACKUP_RESTORE_NOT_ACCEPTED` | The server has `acceptBackupRestore` off, so it restores no database over the network |
| - | `BACKUP_RESTORE_IN_PROGRESS` | A restore of that database is already under way |
| `CompactionError` | `COMPACTION_UNSUPPORTED` | A caller calls `compact()` on node:sqlite, Bun, or wa-sqlite, on an in-memory database, or on a `file:` URI path |
| `CompactionError` | `COMPACTION_IN_PROGRESS` | A caller starts a compaction, a key change, or a replication engine while a compaction on that database has not finished |
| `CompactionError` | `COMPACTION_ABORTED` | A compaction meets a schema change or a write that it cannot apply exactly, so Sirannon keeps the original file |
| `ConnectionPoolError` | `CONNECTION_POOL_ERROR` | The pool is closed, exhausted, or misconfigured |
| `MaxDatabasesError` | `MAX_DATABASES` | A caller opens more databases than the configured cap allows |
| `ExtensionError` | `EXTENSION_ERROR` | Sirannon cannot load a native SQLite extension |
| - | `INVALID_DRIVER` | The driver configuration fails validation |
| - | `INVALID_SYNCHRONOUS` | The caller supplies an unknown `synchronous` level |
| - | `ROW_COUNTS_UNSUPPORTED` | The better-sqlite3 driver opens a database with `rowCounts: true` while `@delali/sirannon-sqlite` is missing, has no build for this platform, contains a build that fails to load, or loads a build that counts no rows. A glibc build fails to load on a musl host, for example |
| `ExecutionTimeoutError` | `EXECUTION_TIMEOUT` | A call executes past its `executionTimeoutMs`. SQLite stops the statement, after which Sirannon rolls back the call's transaction so that the call writes nothing. Every later statement of that transaction fails with this code too |
| - | `INVALID_EXECUTION_TIMEOUT` | A caller passes an `executionTimeoutMs` other than a whole number from 1 to 2147483647 |
| - | `EXECUTION_TIMEOUT_UNSUPPORTED` | A caller passes `executionTimeoutMs` on a driver whose `executionTimeouts` capability is `false`, or the better-sqlite3 driver opens a database with `executionTimeouts: true` while `@delali/sirannon-sqlite` is missing, has no build for this platform, or loads a build that cannot interrupt a statement |
| - | `INVALID_DURABILITY` | A load passes a `durability` other than `'off'` or `'normal'` |
| - | `DURABILITY_RESTORE_FAILED` | Sirannon fails to restore the configured durability after a load commits. After any failed restore, Sirannon tries the restore again before each later write. Whenever that try fails, the write fails with this code without executing |
| - | `BULK_LOAD_IN_TRANSACTION` | A caller calls `bulkLoad` inside a `transaction` callback, where `Transaction.executeBatch` writes the rows |
| - | `CHECKPOINT_IN_TRANSACTION` | A caller calls `checkpoint` inside a `transaction` callback, where SQLite checkpoints no log. Call it once the transaction ends |
| - | `SNAPSHOT_IN_PROGRESS` | A caller reads or writes while a device-sync snapshot load replaces the database |
| - | `SHUTDOWN` | A caller uses the registry after it shuts down |
| - | `SHUTDOWN_ERROR` | One or more databases fail to close during shutdown |
| - | `LIFECYCLE_DISPOSED` | A caller resolves a database after the lifecycle manager shuts down |
| - | `INTERNAL_SCHEMA_ERROR` | An internal-table identifier, column type, or default fails validation, or a schema version is outside the `PRAGMA user_version` range |

A dash in the class column means that Sirannon raises the base `SirannonError` with that code, so match on `err.code` there.

## Encryption

Sirannon raises each of these codes as an `EncryptionError`. The key and the key change that these codes refer to are in the [encryption guide](encryption.md).

| Code | When |
| --- | --- |
| `ENCRYPTION_UNSUPPORTED` | The driver cannot encrypt, the better-sqlite3 driver was created without `encryption: true`, the database is in memory, the Expo app contains no SQLCipher 4.6.0 or later, or `changeEncryption` on Expo finds no expo-file-system 19.0.0 or later |
| `INVALID_ENCRYPTION_KEY` | The key function returns something other than exactly 32 bytes |
| `ENCRYPTION_KEY_UNAVAILABLE` | The key function throws or rejects, and the error's `cause` contains that failure |
| `ENCRYPTION_KEY_MISSING` | A caller opens an encrypted file without a key |
| `ENCRYPTION_KEY_REJECTED` | The key fails the authentication check of the first page, because the key is wrong or because the other driver's scheme encrypted the file |
| `DATABASE_NOT_ENCRYPTED` | A caller gives a key for a plaintext file |
| `ENCRYPTED_PAGE_CORRUPT` | A statement reads a page after the first that fails its authentication check |
| `ENCRYPTION_REQUIRED` | A peer with a plaintext database asks an encrypted node for batches or a snapshot |
| `ENCRYPTION_CHANGE_IN_PROGRESS` | A caller starts a key change, a compaction, or a replication engine while a key change on that database has not finished |
| `ENCRYPTION_CHANGE_ABORTED` | A key change meets a schema change or a write that it cannot apply exactly, so Sirannon keeps the database under its current key |

## Object storage

Sirannon raises each of these codes as a `StorageError`, and the `cause` contains the error from your store when there is one. The [object storage guide](object-storage.md) explains the mode.

| Code | When | What to do |
| --- | --- | --- |
| `INVALID_STORAGE` | An option is out of range, the store lacks a function that the mode needs, or the database is outside WAL mode | Correct the options |
| `STORAGE_UNSUPPORTED` | The driver lacks `objectStorage: true`, the database is in memory or opens by URI, the file system cannot free the space of single pages, or a replica receives a call that only the primary can perform | Change the setup, or make the call on the primary |
| `STORAGE_REQUIRED` | A caller opens the local file of a database in the mode, or a path with an unfinished restore into the store, without the `storage` option | Pass the `storage` option with the store and the name of that database |
| `STORAGE_UNAVAILABLE` | A call needs the store, and the store fails or passes `requestTimeoutMs` | Try again; read the row first when you repeat a write under `confirmWrites: 'store'`, because the local disk can hold it |
| `STORAGE_PENDING_LIMIT` | The waiting writes reach `maxPendingBytes`, so the write changes nothing | Send the write again once the store answers and `pendingBytes` falls |
| `STORAGE_PAGE_ABSENT` | A read with `localPagesOnly` needs a page that the disk lacks, or a replica holds changes that it cannot read | Send the read without `localPagesOnly`; a replica joins its group again without any action |
| `STORAGE_CORRUPT` | A page or a record from the store fails its check, or a piece is missing | Restore the database from a backup, and check that only Sirannon deletes its pieces |
| `STORAGE_CONFLICT` | The store holds another database under the name, another server uploads to it, or another move or process uses the file | Give each database a separate name, and let one server or one group use each name |

## Writer worker

| Code | When | Retry? |
| --- | --- | --- |
| `WRITE_OVERLOADED` | More writes are pending than `maxPendingWrites` allows, or the writer sheds a queued write when an earlier deadline expires. The server answers 503 with `Retry-After`. | Yes, because the write never executes |
| `WRITER_WORKER_TIMEOUT` | The writer reports no outcome within twice `writeTimeoutMs` | Only after reconciling, because the outcome is indeterminate |
| `WRITER_WORKER_EXIT` | The writer crashes or exits, so the host rejects every write in flight, and every later statement of a `transaction` callback that the crash rolled back | Only after reconciling, because a write in flight can commit before the crash |
| `WRITER_WORKER_FATAL` | The writer exhausts its restart budget, so every later write fails | No. Restart the process |
| `WRITER_WORKER_UNAVAILABLE` | The host receives a write while no writer is available | Yes, because the write never reaches the writer |
| `WRITER_WORKER_CLOSED` | The host receives a write after the writer closes, or the writer closes while the write is in flight | Reconcile first when the write is already in flight |
| `WRITER_WORKER_POST_FAILED` | The host cannot post the operation to the writer | Yes, because the write never reaches the writer |
| `WRITER_WORKER_NO_PORT` | The writer entry point starts outside a worker thread | No. Fix the configuration |
| `WRITER_WORKER_UNSUPPORTED` | You enable `writerWorker` on a driver with no worker entry, so the database refuses to open | No. Change the driver or the option |
| `INVALID_WRITER_WORKER` | A `writerWorker` value is out of range | No. Fix the configuration |

## Migrations

| Code | When |
| --- | --- |
| `MIGRATION_ERROR` | A migration step fails while Sirannon applies it |
| `MIGRATION_VALIDATION_ERROR` | A migration definition fails validation, or a pending migration uses a pragma that is neither a Sirannon pragma nor one that SQLite's `pragma_list` reports |
| `MIGRATION_DUPLICATE_VERSION` | Two migrations share a version |
| `MIGRATION_NO_DOWN` | A caller requests a rollback of a migration that has no `down` |
| `MIGRATION_SOURCE_INVALID` | The registry migration source returns something other than a list |
| `MIGRATION_CHECKSUM_MISMATCH` | An applied migration's stored checksum no longer matches its SQL |
| `MIGRATION_BASELINE_GAP` | A history below a baseline lacks the bridging migrations |
| `MIGRATION_CONCURRENT` | Another process migrates the same file at the same time, so Sirannon cannot apply the migration safely |
| `MIGRATION_ROLLBACK_ERROR` | A rollback step fails |
| `EXPIRY_RULE_ERROR` | A caller drops the last index that an [expiry rule](core.md#row-expiry) can use, or `migrate` or `rollback` finds an applied migration that declares a rule that is missing from the database |
| `ROW_EXPIRY_NOT_LOADED` | A caller opens a writable database that contains an expiry rule, or a replica receives a rule, while the registry has no `rowExpiry` |

## Server and requests

| Code | When |
| --- | --- |
| `INVALID_REQUEST` | The request body structure is invalid |
| `INVALID_JSON` | The body or WebSocket message is not valid JSON |
| `EMPTY_BODY` | The request body is empty |
| `PAYLOAD_TOO_LARGE` | The body or message exceeds `maxBodyBytes` |
| `INTERNAL_ERROR` | An unexpected error stops the server while it handles the request |
| `HOOK_ERROR` | The `authenticate` hook returns a refusal object, or it throws an error that lacks an integer `status` from 400 to 599, a non-empty string `code`, or a string `message`. The server returns the same code when the `authorizeClusterStatus` hook throws |
| `NOT_FOUND` | The route does not exist, or cluster status is absent or refused |
| `INVALID_MAX_BODY_BYTES` | `maxBodyBytes` is not a positive integer that the transport can enforce exactly |
| `INVALID_WS_BACKPRESSURE` | `maxWebSocketBackpressureBytes` fails validation or is below `maxBodyBytes` |
| `INVALID_CLOSE_TIMEOUT` | The `timeoutMs` passed to `server.close()` is not a whole number from 0 to 2,147,483,647 |
| `INVALID_BACKUP_RESTORE` | `acceptBackupRestore` is on and the server has no `authenticate` hook |
| `INVALID_ENCRYPTION_CHANGE` | `acceptEncryptionChange` is on and the server has no `authenticate` hook or no `encryptionKeys` function |
| `ENCRYPTION_CHANGE_NOT_ACCEPTED` | The server has `acceptEncryptionChange` off, so it changes no key over the network |
| `INVALID_DEVICE_SYNC` | `acceptDeviceSync` is on and the server has no `authenticate` hook |
| `BULK_LOAD_UNSUPPORTED` | The execution target provides no bulk load |
| `INVALID_MESSAGE` | A WebSocket message lacks a required field or has a field of the wrong type |
| `UNKNOWN_TYPE` | A WebSocket message has an unrecognised type |
| `HANDLER_CLOSED` | The WebSocket handler is shutting down |
| `DUPLICATE_SUBSCRIPTION` | A subscription with the same ID already exists on the connection |
| `SUBSCRIPTION_NOT_FOUND` | An unsubscribe refers to a subscription that does not exist |
| `CDC_UNSUPPORTED` | Subscriptions need a file-based database, and this one is in memory |

## Registered operations

| Code | When |
| --- | --- |
| `UNKNOWN_QUERY` | The server has no operation of that name for the database |
| `MISSING_ARGUMENT` | A declared argument is missing from the request |
| `ARGUMENT_NOT_ALLOWED` | The caller supplies an undeclared argument, or one that the server fills from identity |
| `IDENTITY_REQUIRED` | An operation fills an argument from identity and the request has none |
| `REGISTRY_MISMATCH` | A live query echoes a registry digest that this server does not serve |
| `SQL_NOT_ACCEPTED` | The server accepts no SQL over the network, or a table subscription reaches a server with `acceptSql` off and no `onBeforeSubscribe` hook |
| `UNSUPPORTED_SUBPROTOCOL` | A WebSocket upgrade offers no subprotocol that the server supports |

## Replication

| Error | Code | When |
| --- | --- | --- |
| `ReplicationError` | `REPLICATION_ERROR` | Every other class in this table extends this class, and Sirannon raises it for a replication failure that no other class describes, such as an expiry rule in a group below feature level 5 |
| `SyncError` | `SYNC_ERROR` | The first sync fails, because the node is not ready, the transfer times out, or a manifest or batch order does not match |
| `ConflictError` | `CONFLICT_ERROR` | A conflict resolver throws on a replicated change; `table` and `rowId` identify the row |
| `TransportError` | `TRANSPORT_ERROR` | A peer is unreachable, or a send fails |
| `BatchValidationError` | `BATCH_VALIDATION_ERROR` | A batch fails its checksum, breaks the schema allowlist, exceeds `maxClockDriftMs`, or contains unsafe DDL |
| `WriteConcernError` | `WRITE_CONCERN_ERROR` | The replicas do not meet the write concern within the timeout |
| `ReadConcernError` | `READ_CONCERN_ERROR` | The node cannot satisfy the requested read concern |
| `TopologyError` | `TOPOLOGY_ERROR` | A replica receives a write with forwarding off, no primary is available, a peer is unauthorised, a node outside its group's members receives a read or a write, or coordinator mode receives a configured address list |
| `CoordinatorError` | `COORDINATOR_UNAVAILABLE` | The node cannot reach the coordinator, or the coordinator cannot prove quorum authority |
| `AuthorityError` | `AUTHORITY_LOST` | A node loses primary or controller authority while it handles work |
| `StalePrimaryError` | `STALE_PRIMARY` | A request, batch, sync message, or forwarded write has a stale primary term |
| `NoSafePrimaryError` | `NO_SAFE_PRIMARY` | No eligible in-sync replica is safe to promote |
| `NodeNotInSyncError` | `NODE_NOT_IN_SYNC` | The node is alive but outside the group's in-sync set |
| `NodeDrainingError` | `NODE_DRAINING` | The node is in maintenance drain mode |
| `ProtocolVersionMismatchError` | `PROTOCOL_VERSION_MISMATCH` | Node compatibility metadata is incompatible with the cluster |
| `UnsafeRecoveryRequiredError` | `UNSAFE_RECOVERY_REQUIRED` | Automatic recovery needs explicit operator action |
| `ReplicationError` | `REPLICATION_ACTIVE` | A caller requests a key change or a restore during replication, or tries to [compact](replication.md#compact-a-node) a live replica or a live primary below feature level 6 |

`@delali/sirannon-db/replication` exports every class above. `FailoverError` is the shared base of `NoSafePrimaryError` and `UnsafeRecoveryRequiredError`.

## Device sync

| Code | When |
| --- | --- |
| `MIGRATION_REQUIRED` | The device schema version is behind the server, so the device migrates before it syncs |
| `SCHEMA_AHEAD` | The device schema version is ahead of the server, so the server migrates first |
| `SYNC_UNSUPPORTED` | The execution target applies no changes, or the server predates device sync |
| `SNAPSHOT_UNSUPPORTED` | A device requests a snapshot of an in-memory database |
| `SNAPSHOT_CHECKSUM_MISMATCH` | A downloaded snapshot page fails checksum verification |
| `DEVICE_SYNC_NOT_ACCEPTED` | The server has `acceptDeviceSync` off, so it serves no device sync |
| `DEVICE_CLOCK_AHEAD` | A pushed change is stamped more than five minutes ahead of the server clock |
| `DEVICE_NOT_SUBSCRIBED` | An acknowledgement refers to a device that has no subscription on that connection |

## Client

| Code | When |
| --- | --- |
| `CONNECTION_ERROR` | The client fails to connect to the server |
| `UNAUTHORIZED` | The server refuses the WebSocket upgrade as unauthenticated and closes with 4401 |
| `FORBIDDEN` | The server refuses the WebSocket upgrade as not permitted and closes with 4403 |
| `TIMEOUT` | A request exceeds the configured timeout |
| `TRANSPORT_ERROR` | The current transport does not support this operation, such as a live query over HTTP, or you close the client before the request finishes |
| `INVALID_RESPONSE` | The server returns a response that the client cannot parse, or one that lacks the shape that the protocol defines, such as a JSON body that is not an object |
| `ROUTING_ERROR` | The routing metadata contains no usable primary or read endpoint |
| `NO_SAFE_PRIMARY` | The topology client has no current primary for a write |
| `INVALID_ARGUMENT` | A client argument fails validation, such as a per-call read concern on the topology transport |
| `UNKNOWN_ERROR` | An error response has no recognisable code |

## Optional packages

Sirannon raises these codes in your process when it starts a server, a transport, or a coordinator. The message contains the name of the missing package and the command that installs it.

| Code | When |
| --- | --- |
| `SERVER_DEPENDENCY_MISSING` | `server.listen()` cannot load uWebSockets.js |
| `TRANSPORT_DEPENDENCY_MISSING` | The gRPC transport cannot load `@grpc/grpc-js`, `@bufbuild/protobuf`, or `grpc-health-check` when the engine starts |
| `COORDINATOR_DEPENDENCY_MISSING` | The etcd coordinator cannot load `etcd3` when the engine first calls it |

## Retrying

`WRITE_OVERLOADED` means that the writer sheds the write before it executes, so the same request is safe to send again once the `Retry-After` interval passes. `WRITER_WORKER_TIMEOUT` leaves the outcome indeterminate, so reconcile the state before you retry anything that is not idempotent.

`STALE_PRIMARY`, `AUTHORITY_LOST`, `COORDINATOR_UNAVAILABLE`, `NO_SAFE_PRIMARY`, and `CONNECTION_ERROR` mean that the client's routing metadata is out of date. In coordinator mode, the topology client refreshes that metadata and retries a read once. For a write, it raises the error, so you decide whether to send the write again.

Sirannon raises a validation code such as `INVALID_WRITER_WORKER`, `INVALID_MAX_BODY_BYTES`, or `INVALID_DRIVER` for a configuration mistake, so fix the configuration before you try again.

The client raises `UNAUTHORIZED` and `FORBIDDEN` for a refused WebSocket upgrade. The client leaves that connection closed, so issue a fresh credential and build a new client.

## HTTP status codes

| Status | Codes |
| --- | --- |
| 400 | `INVALID_REQUEST`, `INVALID_JSON`, `EMPTY_BODY`, `INVALID_READ_LIMIT`, `INVALID_EXECUTION_TIMEOUT`, `QUERY_ERROR`, `TRANSACTION_ERROR`, `INVALID_DURABILITY`, `INVALID_SYNCHRONOUS`, `BATCH_VALIDATION_ERROR`, `MISSING_ARGUMENT`, `ARGUMENT_NOT_ALLOWED`, `UNSUPPORTED_SUBPROTOCOL`, `DEVICE_CLOCK_AHEAD` |
| 401 | `IDENTITY_REQUIRED` |
| 403 | `READ_ONLY`, `FORBIDDEN_SQL`, `HOOK_DENIED`, `SQL_NOT_ACCEPTED`, `BACKUP_RESTORE_NOT_ACCEPTED`, `DEVICE_SYNC_NOT_ACCEPTED`, `ENCRYPTION_CHANGE_NOT_ACCEPTED` |
| 404 | `DATABASE_NOT_FOUND`, `NOT_FOUND`, `UNKNOWN_QUERY` |
| 409 | `STALE_PRIMARY`, `PROTOCOL_VERSION_MISMATCH`, `MIGRATION_REQUIRED`, `SCHEMA_AHEAD`, `REGISTRY_MISMATCH`, `BACKUP_CHAIN_BROKEN`, `BACKUP_RESTORE_IN_PROGRESS`, `ENCRYPTION_CHANGE_IN_PROGRESS`, `ENCRYPTION_REQUIRED`, `REPLICATION_ACTIVE`, `EXPIRY_RULE_ERROR`, `STORAGE_CONFLICT` |
| 413 | `PAYLOAD_TOO_LARGE` |
| 422 | `EXECUTION_TIMEOUT` |
| 500 | `INTERNAL_ERROR`, `HOOK_ERROR`, `WRITER_WORKER_TIMEOUT`, `INVALID_ENCRYPTION_KEY`, `ENCRYPTION_KEY_MISSING`, `ENCRYPTION_KEY_REJECTED`, `DATABASE_NOT_ENCRYPTED`, `ENCRYPTED_PAGE_CORRUPT`, `ENCRYPTION_CHANGE_ABORTED`, `INVALID_STORAGE`, `STORAGE_REQUIRED`, `STORAGE_CORRUPT`, `STORAGE_PAGE_ABSENT` |
| 501 | `BULK_LOAD_UNSUPPORTED`, `SYNC_UNSUPPORTED`, `BACKUP_UNSUPPORTED`, `ENCRYPTION_UNSUPPORTED`, `COLUMN_DETAILS_UNSUPPORTED`, `EXECUTION_TIMEOUT_UNSUPPORTED`, `STORAGE_UNSUPPORTED` |
| 502 | `BACKUP_DESTINATION_ERROR` |
| 503 | `DATABASE_CLOSED`, `SHUTDOWN`, `READ_CONCERN_ERROR`, `COORDINATOR_UNAVAILABLE`, `AUTHORITY_LOST`, `NO_SAFE_PRIMARY`, `NODE_NOT_IN_SYNC`, `NODE_DRAINING`, `UNSAFE_RECOVERY_REQUIRED`, `WRITE_OVERLOADED`, `ENCRYPTION_KEY_UNAVAILABLE`, `STORAGE_UNAVAILABLE`, `STORAGE_PENDING_LIMIT` |

The server answers a code outside the table with 500, and it answers a `RequestDeniedError` with the status that you give it.

The normative code list that every implementation shares is in [`packages/spec/07-errors.md`](../packages/spec/07-errors.md).
