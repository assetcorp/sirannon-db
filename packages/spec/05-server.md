# Sirannon Server Specification

The server exposes databases over HTTP and WebSocket. Endpoint paths and message formats are normative for client-server interoperability. Every implementation that ships a server module must follow these contracts.

---

## Server Configuration

```text
ServerOptions {
  host?:                          string   (default: '127.0.0.1')
  port?:                          number   (default: 9876)
  cors?:                          boolean or CorsOptions
  maxBodyBytes?:                  number   (default: 1_048_576)
  maxWebSocketBackpressureBytes?: number   (default: max(16_777_216, maxBodyBytes))
  cdcRetentionMs?:                number   (default: 3_600_000)
  deviceCursorRetentionMs?:       number   (default: 2_592_000_000)   -- see 08-device-sync.md
  maxChangesHeldForDevice?:       number   (default: 0, unlimited)    -- see 08-device-sync.md
  maxUnacknowledgedChanges?:      number   (default: 1_000)           -- see 08-device-sync.md
  authenticate?:                  AuthenticateHook
  operations?:                    OperationRegistry
  sharedOperations?:              DatabaseOperations
  acceptSql?:                     boolean  (default: false)
  acceptBackupRestore?:           boolean  (default: false)
  acceptEncryptionChange?:        boolean  (default: false)
  encryptionKeys?:                (databaseId, keyRef: string) -> async EncryptionKey
  acceptDeviceSync?:              boolean  (default: false)           -- see 08-device-sync.md
  resolveExecutionTarget?:        (databaseId) -> ServerExecutionTarget or null
  getReplicationStatus?:          () -> ReplicationStatusInfo or null
  getClusterStatus?:              (databaseId) -> ClusterStatusInfo or null
  authorizeClusterStatus?:        ClusterStatusAuthorizer
  replicationNode?:               ReplicationNode                     -- see 09-failover.md
}

CorsOptions { origin?: string or List<string>, methods?: List<string>, headers?: List<string> }
```

`maxBodyBytes` must be a positive integer; a transport that stores the limit in a narrower type than the configured value must refuse to start with `INVALID_MAX_BODY_BYTES` rather than enforce a truncated limit (the reference caps the value at 4,294,967,295). `maxWebSocketBackpressureBytes` must be a positive integer of at least `maxBodyBytes`, so one reply frame always fits, and is subject to the same rule with `INVALID_WS_BACKPRESSURE`.

With a `replicationNode`, the server must take each hosted database's execution target and cluster status from that node and add the node's status to `GET /health/ready`. A configured `resolveExecutionTarget` or `getClusterStatus` replaces only that part.

`cdcRetentionMs`, `deviceCursorRetentionMs`, and `maxChangesHeldForDevice` must apply to every database of the registry that this server serves, unless the options of the database or of the registry set the matching field (see [Change-Log Retention](02-core.md#change-log-retention)). When several servers serve one registry, an implementation must apply the longest windows and the highest limit, where 0 is the highest limit. After the servers close, an implementation must keep applying their settings until the next server starts.

### Closing the Server

```text
close(options?: { timeoutMs?: number (default: 30_000) }): async -> void
```

`close` must stop listening before it waits for any request, and it must stop every subscription. An application must call `close` before it shuts the registry down, so that the shutdown closes no database that a request is still using.

The server must let every HTTP request whose body has arrived send its reply. It must close the connection of a request whose body is still arriving at once, so that a stalled upload cannot hold `close` open. A request that arrives on an open HTTP connection after `close` begins must lose its connection with no reply. Once no request is in progress and every WebSocket connection has closed, the server must end every remaining connection, idle keep-alive connections included.

On a WebSocket connection the server must let every request in progress send its reply, and it must answer each message that arrives after `close` begins with `HANDLER_CLOSED`. The server must close the connection with close code 1001 once its outbound buffer has emptied, so that the client receives every reply before the close frame. A connection whose upgrade completes after `close` begins must receive `HANDLER_CLOSED` and then close code 1001.

`timeoutMs` bounds the wait. When it passes before every request has replied, the server must end every remaining connection at that moment and resolve, and a request still in progress then sends no reply. The default equals the client's default `requestTimeout` (see [06-client.md](06-client.md)), since a client on default settings stops waiting for a reply after that long. `timeoutMs` must be a non-negative integer; `close` must fail any other value, and a value longer than the implementation's timer can hold, with `INVALID_CLOSE_TIMEOUT` and keep serving (the reference caps the value at 2,147,483,647).

### Authentication

```text
AuthenticateHook = (ctx: RequestContext) -> Identity or null, or async of either
RequestContext   { headers: Map<string, string>, method, path, databaseId?, remoteAddress }
```

The server must invoke `authenticate` before every `/db/{id}` request: the HTTP data routes, the backup routes, `GET /db/{id}/cluster`, and the WebSocket upgrade. It must not invoke the hook for `GET /health`, `GET /health/ready`, or `GET /capabilities`. The hook returns the identity for the request, or nothing for an anonymous request. To reject a request, the hook throws. An error carrying an integer `status` from 400 to 599, a non-empty string `code`, and a string `message` must produce that status, code, and message, whatever the class of the error; any other error, including a Sirannon error with no `status`, must produce status 500 with code `HOOK_ERROR`. Sirannon defines no built-in authentication, so the hook is where an implementation authenticates a request.

On the WebSocket upgrade the server must complete the handshake and close immediately with code 4401 for a refusal of status 401 and 4403 for a refusal of status 403, carrying the error code and message as the close reason. A refusal of any other status must produce the HTTP status response.

### Registered Operations

```text
OperationRegistry  = Map<databaseId, DatabaseOperations>
DatabaseOperations = {
  reads?:  Map<name, { args?: List<string>, fromIdentity?: Map<string, identityField>,
                       columns?: List<string>, statement: (args) -> Statement }>
  writes?: Map<name, { args?: List<string>, fromIdentity?: Map<string, identityField>,
                       statements: (args) -> Statement or List<Statement> }>
}

Statement { sql: string, params?: Params }
```

A caller invokes a registered operation by name, and the request carries no SQL. The registry is server-side code, keyed by database identifier. `args` declares the argument names a caller may supply. `fromIdentity` maps an argument name to a field of the identity `authenticate` returned, and the server must supply that argument itself. A request supplying an argument named in `fromIdentity` must fail with `ARGUMENT_NOT_ALLOWED`; the server must not override the supplied value instead. An implementation must constrain `fromIdentity` values to the fields of the identity type, so that a wrong field name fails to compile.

`sharedOperations` is one set of reads and writes that the server serves for every database identifier, including a database that the registry opens after the server starts. The server must resolve a name against the entry for that database in `operations` first and against `sharedOperations` second.

A read contains exactly one statement and an optional `columns` list of what that statement returns. A write contains one or more statements, and the server must run them in a single transaction. The server passes the resolved arguments to both. It serves them over HTTP at `POST /db/{id}/query/{name}` and `POST /db/{id}/execute/{name}`, over WebSocket through a `query` or an `execute` message carrying `name`, and opens a live query over a read when a `subscribe` message names one.

A server configured with `operations` or `sharedOperations` must announce `query.named` through `GET /capabilities` and include `registry.digest`, a hash over every registered database identifier, operation kind, operation name, and argument name. An implementation must hash each shared operation under a separate kind, so that moving an operation between `operations` and `sharedOperations` changes the digest. The digest must change whenever the contract a client generates against changes, which is how a client detects a rolling deploy. A server that accepts SQL statements over the network must announce `query.sql`, and a server that rejects them must omit the token, because a client tests for its absence before sending SQL.

### Execution Target

```text
ServerExecutionTarget {
  query(sql, params?, options?):        async -> List<Map<string, any>>
  execute(sql, params?, options?):      async -> ExecuteResult
  transaction(fn, options?):            async -> any
  executeTransaction?(statements, options?): async -> List<ExecuteResult>
  bulkLoad?(sql, paramsBatch, options?):     async -> BulkLoadResult
  queryForWire?(sql, params?, options?):     async -> List<Map<string, any>>
  applyChanges?(batch):                      async -> ApplyResult      -- see 08-device-sync.md
  appliedMigrations?():                      async -> List<AppliedMigrationRow>  -- see 08-device-sync.md
}
```

The server resolves a target for each database through `resolveExecutionTarget`, or the registry when none is configured. A resolver returning null fails with `DATABASE_NOT_FOUND`. In coordinator mode the target enforces primary authority, sync readiness, forwarding, and write concern. Optional members gate features: a target without `bulkLoad` fails a served `/load` with `501 BULK_LOAD_UNSUPPORTED`, one without `applyChanges` fails `/changes` with `501 SYNC_UNSUPPORTED`, and one without `queryWithColumns` fails a columns read with `501 COLUMN_DETAILS_UNSUPPORTED`.

---

## Value Encoding

Query result rows, the `row` and `oldRow` of change events, bind parameters (`params`, statement `params`, `paramsBatch`), and subscription `filter` values all follow the [tagged value encoding](02-core.md#tagged-value-encoding-normative): an integer outside the safe range arrives as `{"__sirannon_int":"<decimal>"}` and a BLOB as `{"__sirannon_blob":"<uppercase hex>"}`. A consumer without the client SDK decodes `__sirannon_int` into an arbitrary-precision integer and `__sirannon_blob` into a byte array. A malformed envelope in bind parameters is rejected rather than bound: HTTP responds with `400 INVALID_REQUEST` and WebSocket with `INVALID_MESSAGE`. A `filter` value inside an integer envelope matches rows holding that exact 64-bit integer.

---

## HTTP Endpoints (Normative)

Database endpoints use the prefix `/db/{id}`, where `{id}` is the URL-encoded database identifier. The server must percent-decode `{id}` before it passes `databaseId` to the `authenticate` hook and before it resolves the database. The server must also refuse an `{id}` whose decoded value starts with `/`, `\`, or a drive letter and a colon, or holds a part that is `.` or `..` when `/` and `\` separate it into parts, so that a resolver that joins the identifier onto a directory never receives one that leaves that directory. An identifier such as `a/b` passes this rule. When the server refuses `{id}`, or when `{id}` is not valid percent-encoding, the hook receives the segment as sent, and the server must fail the request with `400 INVALID_REQUEST` once the hook accepts it.

| Method + path | Purpose |
|---------------|---------|
| `POST /db/{id}/query` | Run a read query |
| `POST /db/{id}/query/{name}` | Run a registered read |
| `POST /db/{id}/execute` | Run a write |
| `POST /db/{id}/execute/{name}` | Run a registered write |
| `POST /db/{id}/transaction` | Run statements atomically |
| `POST /db/{id}/batch` | Run one statement over many parameter sets, atomically |
| `POST /db/{id}/load` | Bulk-load rows at relaxed durability |
| `POST /db/{id}/changes` | Apply a device-sync change batch (see [08-device-sync.md](08-device-sync.md)) |
| `POST /db/{id}/migrations` | List applied migrations (see [08-device-sync.md](08-device-sync.md)) |
| `POST /db/{id}/snapshot` | Snapshot manifest (see [08-device-sync.md](08-device-sync.md)) |
| `POST /db/{id}/snapshot/page` | Snapshot page (see [08-device-sync.md](08-device-sync.md)) |
| `POST /db/{id}/checkpoint` | Checkpoint the write-ahead log |
| `POST /db/{id}/backup` | Run one turn of the checkpoint cycle |
| `GET /db/{id}/backup` | Cycle status and the progress of the run in flight |
| `GET /db/{id}/backup/chain` | List what the backup destination stores |
| `POST /db/{id}/backup/verify` | Read one stored backup back and check it |
| `POST /db/{id}/backup/safe-to-delete` | List the records no restore still needs |
| `POST /db/{id}/backup/restore` | Rebuild the database from a moment |
| `GET /db/{id}/backup/restore` | How that restore went |
| `POST /db/{id}/encryption` | Encrypt the database, change its key, or remove encryption |
| `GET /db/{id}/encryption` | How the database is encrypted, and how its key change went |
| `GET /db/{id}/cluster` | Routing and authority metadata |
| `GET /capabilities` | Announced server capabilities (see [08-device-sync.md](08-device-sync.md)) |
| `GET /health`, `GET /health/ready` | Liveness and readiness |

Request and response bodies are JSON. `lastInsertRowId` is a JSON number when it fits, otherwise a decimal string.

```text
POST /db/{id}/query        { sql, params?, readConcern? }        -> { rows: List<Map> }
POST /db/{id}/query        { sql, params?, readConcern?, shape: 'columns', maxRows?, maxBytes? } -> { columns: List<ColumnDetail>, rows: List<List>, truncated }
POST /db/{id}/execute      { sql, params?, writeConcern? }       -> { changes, lastInsertRowId }
POST /db/{id}/transaction  { statements: List<{sql, params?}>, writeConcern? } -> { results: List<Execute> }
POST /db/{id}/batch        { sql, paramsBatch, writeConcern? }   -> { results: List<Execute> }
POST /db/{id}/load         { sql, paramsBatch, durability?, checkpoint? } -> { rowsLoaded, changes }

POST /db/{id}/query/{name}   { args?, readConcern? }   -> { rows: List<Map> }
POST /db/{id}/execute/{name} { args?, writeConcern? }  -> { results: List<Execute> }
```

The five statement routes and the five statement WebSocket messages must fail a statement whose `sql` is empty, or whose `params` is neither an object nor an array, with `400 INVALID_REQUEST` over HTTP and `INVALID_MESSAGE` over WebSocket. They apply the statement guard of [02-core.md](02-core.md#reserved-identifiers), so a statement that opens, ends, or marks a transaction, or creates or drops a temporary object, fails with `403 FORBIDDEN_SQL` over HTTP and `FORBIDDEN_SQL` over WebSocket. A caller runs several statements in one transaction through `/transaction` or a `transaction` message.

A `/query` body or a `query` message that carries `sql` and sets `shape` to `columns` is a columns read. The server must answer a columns read through [`queryWithColumns`](02-core.md#column-reads) with `columns`, with `rows` as lists in column order under the value encoding, and with `truncated`. The server must fail a request with `400 INVALID_REQUEST` over HTTP and `INVALID_MESSAGE` over WebSocket when it sets `shape` to any value other than `columns`, sets `maxRows` or `maxBytes` to anything other than an integer from 0 to 2^53 - 1, or sets either limit without `shape`. The server must fail a `query` message that carries `name` and sets `shape`, `maxRows`, or `maxBytes` with `INVALID_MESSAGE`.

`acceptSql` governs the five statement routes, the five statement WebSocket messages, and table subscriptions, and defaults to false. With it false, a server must fail `POST /db/{id}/query`, `/execute`, `/transaction`, `/batch`, and `/load`, and a `query`, `execute`, `transaction`, `batch`, or `load` message, with `SQL_NOT_ACCEPTED`. It must also fail a `subscribe` message carrying `table` or `tables` and no `deviceId` with `SQL_NOT_ACCEPTED`, unless the registry has a `beforeSubscribe` hook. It serves its other routes as the options for those routes allow: registered operations, live queries, snapshots, device sync, and backups. The `authenticate` hook, `onBeforeSubscribe`, `onBeforeSnapshot`, and `onBeforePush` are where an implementation refuses a caller on those routes, and a registered operation scopes the rows it returns through the arguments the server fills from identity. A path that matches no route must still fail with `NOT_FOUND`, so that a caller distinguishes a refused capability from a wrong address.

`acceptDeviceSync` governs device sync and defaults to false. With it false, a server must fail `POST /db/{id}/changes`, `/migrations`, `/snapshot`, and `/snapshot/page`, a `subscribe` message carrying `deviceId`, and an `ack` message with `403 DEVICE_SYNC_NOT_ACCEPTED`. It must also omit every `sync.` capability from `GET /capabilities`, so that a device can distinguish such a server from one that predates device sync. A server configured with `acceptDeviceSync` true and no `authenticate` hook refuses to start, with `INVALID_DEVICE_SYNC`.

`{name}` is URL-encoded, and the server must decode it before matching. The server must fail a `{name}` that is not valid percent-encoding with `400 INVALID_REQUEST` once the `authenticate` hook accepts the request. `args` follows the value encoding, and an operation declaring no argument accepts an empty body. A name registered as neither a read nor a write must fail with `UNKNOWN_QUERY` on both routes, and the write route must not resolve a read name. `execute/{name}` returns one result per statement.

`readConcern` carries only `{ level }`; `writeConcern` carries `{ level, timeoutMs? }`. A transaction needs at least one statement; a batch and a load need at least one parameter set.

### GET /db/{id}/cluster

Returns routing metadata; required in coordinator mode, optional in static mode. The metadata names the address of every node in the group, so the endpoint answers only a request that `authorizeClusterStatus` accepts.

```text
ClusterStatusAuthorizer = (ctx: RequestContext) -> boolean or async boolean
```

The `authenticate` hook runs first, as it does for every `/db/{id}` request. The endpoint then fails with `404 NOT_FOUND` when `getClusterStatus` is not configured, when `authorizeClusterStatus` is not configured, or when `authorizeClusterStatus` returns false. The three responses are identical, so a caller cannot tell a refusal from a server that runs no cluster. An authorisation hook that throws fails with `500 HOOK_ERROR`. An accepted request for an unknown database fails with `404 DATABASE_NOT_FOUND`.

Grant this permission to an operator or to another node. An application credential must not hold it, because the node map exposes internal addresses a client can then reach directly.

```text
ClusterStatusInfo {
  databaseId:          string
  replicationGroupId?: string
  role?:               'primary' | 'replica'
  currentPrimary?:     { nodeId, endpoint } or null
  primaryTerm?:        string          -- string, to preserve 64-bit precision
  readEndpoints?:      List<{ nodeId, endpoint, readConcerns: List<'local'|'majority'|'linearizable'> }>
  health:              NodeHealth.state
  healthReason:        NodeHealth.reason
}
```

`health` and `healthReason` carry `NodeHealth`, defined in [09-failover.md](09-failover.md#node-health). When no safe primary exists, `currentPrimary` is null and `health` is `unavailable`.

`readEndpoints` holds one entry per node that counts towards majority and is neither quarantined, draining, nor repairing. A node the group counts as in sync serves `local` and `majority`; a node that has fallen behind serves `local` alone, because a `local` read carries no in-sync requirement. A node running without a coordinator omits `readEndpoints`. In coordinator mode, the server uses the client address in each node's coordinator session as that node's `endpoint`.

A node that watches the coordinator's node sessions must also leave out every node whose session has lapsed (see [09-failover.md](09-failover.md#cluster-coordinator)). A node that reaches no coordinator, and one whose coordinator serves no such watch, lists the group's membership alone.

### Checkpoint Endpoint

```text
POST /db/{id}/checkpoint                                         -> CheckpointResult
```

[02-core.md](02-core.md#checkpoint) defines `CheckpointResult`. The server runs `checkpoint` on the open database and answers once the checkpoint ends, because the result is what the caller asks for. On a database with `backups`, that answer waits for a turn of the cycle, which can take as long as a full copy.

The server runs `authenticate` before this route, as before every `/db/{id}` request, and serves it whatever `acceptSql` is set to. The body may be empty, and a body that parses as JSON but is not an object fails with `400 INVALID_REQUEST`. An identifier with no database open fails with `404 DATABASE_NOT_FOUND`, and a read-only database fails with `403 READ_ONLY`.

### Backup Endpoints

The server serves the backup routes to an operator. It runs `authenticate` before each of them, as before every `/db/{id}` request, and defines no separate authorisation hook: `RequestContext` states `method` and `path`, so one hook accepts an identity on the data routes and refuses it here.

```text
POST /db/{id}/backup                                             -> 202 { started: true }
GET  /db/{id}/backup                                             -> BackupCycleStatus
GET  /db/{id}/backup/chain                                       -> { chains: List<BackupChain> }
POST /db/{id}/backup/verify          { name }                    -> BackupVerifyResult
POST /db/{id}/backup/safe-to-delete  { restorableFrom? }         -> { records: List<BackupChainRecord> }
POST /db/{id}/backup/restore         { moment?, batchSize? }     -> 202 { started: true }
GET  /db/{id}/backup/restore                                     -> BackupRestoreStatus
```

[02-core.md](02-core.md) defines `BackupCycleStatus`, `BackupVerifyResult`, `BackupChain`, `BackupChainRecord`, `BackupRestoreProgress`, and `BackupRestoreReport`.

The server must leave `sourcePath` out of `lastRun` and `destPath` out of `report`, because each states a file path on the server. It must give `lastError`, `error`, and `reopenError` the message that an error response for the same failure carries.

A body whose every field is optional may be empty. A missing `name`, a `moment` or `restorableFrom` below zero or fractional, a `batchSize` outside one to 4096, and a body that parses as JSON but is not an object each fail with `400 INVALID_REQUEST`.

Every route but `GET /db/{id}/backup/restore` addresses an open database. An identifier with none open fails with `404 DATABASE_NOT_FOUND`, and a database opened without `backups` fails with `501 BACKUP_UNSUPPORTED`.

The server answers `POST /db/{id}/backup` with `202` once it has accepted the turn, and must not wait for that turn. `GET /db/{id}/backup` reports the outcome. A turn triggered while another is under way queues behind it, and every turn triggered before that queued turn begins joins it, so at most one turn waits.

`acceptBackupRestore` governs `POST /db/{id}/backup/restore` and defaults to false. With it false, the server fails that route with `403 BACKUP_RESTORE_NOT_ACCEPTED` before it resolves the database. A server configured with `acceptBackupRestore` true and no `authenticate` hook refuses to start, with `INVALID_BACKUP_RESTORE`.

A restore rebuilds the database at the path it already occupies, from the chain that the backups of that database form. It applies the `destinationTimeoutMs` the operator opened that database with. The server closes the database, which captures its log a final time; discards the cycle state and the staged captures of the chain it was extending; rebuilds the file; and opens the database again under the same identifier with the settings it had. That order is normative: an implementation discards the state before it replaces the file, so that no process resumes capturing onto a chain a restore has replaced.

The server answers `404 DATABASE_NOT_FOUND` for that identifier on every route while the rebuild proceeds. The first turn after the reopen starts a fresh chain with a full copy. A rebuild that fails still opens the database again. A close that fails leaves nothing open under the identifier. A reopen that fails after a rebuild succeeded reports `done`, with the report and a `reopenError`.

The server answers `POST /db/{id}/backup/restore` with `202` and must not wait. A second restore of the same database while one is under way fails with `409 BACKUP_RESTORE_IN_PROGRESS`. A database with a running replication engine registered must fail `POST /db/{id}/backup/restore` with `409 REPLICATION_ACTIVE` before the server closes it.

```text
BackupRestoreStatus {
  state:        'idle' | 'running' | 'done' | 'failed'
  moment?:      number
  startedAt?:   number
  finishedAt?:  number
  progress?:    BackupRestoreProgress
  report?:      BackupRestoreReport
  error?:       { code: string, message: string }
  reopenError?: { code: string, message: string }
}
```

`GET /db/{id}/backup/restore` reads the record that the server keeps, so it answers while that database is closed. It reports `idle` where no restore has started since the server did, and the server keeps one record per identifier, replaced by each new restore. `error` and `reopenError` state a message only where a `SirannonError` supplied one.

### Encryption Endpoints

The server serves the encryption routes to an operator, and runs `authenticate` before each of them.

```text
POST /db/{id}/encryption  { keyRef: string or null }  -> 202 { started: true }
GET  /db/{id}/encryption                              -> EncryptionStatus
```

[02-core.md](02-core.md#encryption) defines `EncryptionStatus`.

`acceptEncryptionChange` governs `POST /db/{id}/encryption` and defaults to false. With it false, the server must fail that route with `403 ENCRYPTION_CHANGE_NOT_ACCEPTED` before it resolves the database. A server configured with `acceptEncryptionChange` true and no `authenticate` hook or no `encryptionKeys` function must refuse to start with `INVALID_ENCRYPTION_CHANGE`.

The server must resolve `keyRef` to a key through `encryptionKeys` before it answers, so that no key crosses the wire, and must start the change with that key, or with no key where `keyRef` is null. A `keyRef` that is not a string of 1 to 256 characters or null, and a missing `keyRef`, must fail with `400 INVALID_REQUEST`. The server answers `202` once the change has started, and must not wait for it to end. Both routes address an open database, and an identifier with none open fails with `404 DATABASE_NOT_FOUND`.

### Error Responses

```json
{ "error": { "code": "QUERY_ERROR", "message": "no such table: orders", "details": {} } }
```

`details` is present only when non-empty; coordinator-mode errors use it for routing context such as `currentPrimary`, `primaryTerm`, or `serverVersion`.

A server must send no server file path to a client, over HTTP or WebSocket. For `DATABASE_OPEN_FAILED`, `EXTENSION_ERROR`, `ROW_COUNTS_UNSUPPORTED`, `EXECUTION_TIMEOUT_UNSUPPORTED`, `SERVER_DEPENDENCY_MISSING`, `TRANSPORT_DEPENDENCY_MISSING`, `COORDINATOR_DEPENDENCY_MISSING`, `ENCRYPTION_UNSUPPORTED`, `INVALID_ENCRYPTION_KEY`, `ENCRYPTION_KEY_UNAVAILABLE`, `ENCRYPTION_KEY_MISSING`, `ENCRYPTION_KEY_REJECTED`, `DATABASE_NOT_ENCRYPTED`, `ENCRYPTED_PAGE_CORRUPT`, `ENCRYPTION_REQUIRED`, `ENCRYPTION_CHANGE_IN_PROGRESS`, `ENCRYPTION_CHANGE_ABORTED`, `COMPACTION_UNSUPPORTED`, `COMPACTION_IN_PROGRESS`, `COMPACTION_ABORTED`, `BACKUP_ERROR`, `INVALID_STORAGE`, `STORAGE_UNSUPPORTED`, `STORAGE_REQUIRED`, `STORAGE_UNAVAILABLE`, `STORAGE_PAGE_ABSENT`, `STORAGE_PENDING_LIMIT`, `STORAGE_CORRUPT`, `STORAGE_CONFLICT`, and `BACKUP_DESTINATION_ERROR`, whose messages name files on the server, a server must send a fixed message for the code and no `details`, and keep the full error for the operator. A server must also send a fixed message and no `details` for `EXECUTION_TIMEOUT`, because the engine reports a different message depending on where SQLite stopped the statement.

### HTTP Status Codes

| Status | Codes |
|--------|-------|
| 400 | `INVALID_REQUEST`, `INVALID_JSON`, `EMPTY_BODY`, `QUERY_ERROR`, `TRANSACTION_ERROR`, `INVALID_DURABILITY`, `INVALID_SYNCHRONOUS`, `INVALID_READ_LIMIT`, `INVALID_EXECUTION_TIMEOUT`, `BATCH_VALIDATION_ERROR`, `MISSING_ARGUMENT`, `ARGUMENT_NOT_ALLOWED`, `UNSUPPORTED_SUBPROTOCOL`, `DEVICE_CLOCK_AHEAD` |
| 401 | `IDENTITY_REQUIRED` |
| 403 | `READ_ONLY`, `FORBIDDEN_SQL`, `HOOK_DENIED`, `SQL_NOT_ACCEPTED`, `BACKUP_RESTORE_NOT_ACCEPTED`, `DEVICE_SYNC_NOT_ACCEPTED`, `ENCRYPTION_CHANGE_NOT_ACCEPTED` |
| 404 | `DATABASE_NOT_FOUND`, `NOT_FOUND`, `UNKNOWN_QUERY` |
| 409 | `EXPIRY_RULE_ERROR`, `STALE_PRIMARY`, `PROTOCOL_VERSION_MISMATCH`, `MIGRATION_REQUIRED`, `SCHEMA_AHEAD`, `REGISTRY_MISMATCH`, `BACKUP_CHAIN_BROKEN`, `BACKUP_RESTORE_IN_PROGRESS`, `ENCRYPTION_CHANGE_IN_PROGRESS`, `COMPACTION_IN_PROGRESS`, `ENCRYPTION_REQUIRED`, `REPLICATION_ACTIVE`, `STORAGE_CONFLICT` |
| 413 | `PAYLOAD_TOO_LARGE` |
| 422 | `EXECUTION_TIMEOUT` |
| 500 | `INTERNAL_ERROR`, `HOOK_ERROR`, `WRITER_WORKER_TIMEOUT`, `INVALID_ENCRYPTION_KEY`, `ENCRYPTION_KEY_MISSING`, `ENCRYPTION_KEY_REJECTED`, `DATABASE_NOT_ENCRYPTED`, `ENCRYPTED_PAGE_CORRUPT`, `ENCRYPTION_CHANGE_ABORTED`, `COMPACTION_ABORTED`, `INVALID_STORAGE`, `STORAGE_REQUIRED`, `STORAGE_CORRUPT`, `STORAGE_PAGE_ABSENT` |
| 501 | `BULK_LOAD_UNSUPPORTED`, `SYNC_UNSUPPORTED`, `BACKUP_UNSUPPORTED`, `ENCRYPTION_UNSUPPORTED`, `COMPACTION_UNSUPPORTED`, `COLUMN_DETAILS_UNSUPPORTED`, `EXECUTION_TIMEOUT_UNSUPPORTED`, `STORAGE_UNSUPPORTED` |
| 502 | `BACKUP_DESTINATION_ERROR` |
| 503 | `DATABASE_CLOSED`, `SHUTDOWN`, `READ_CONCERN_ERROR`, `COORDINATOR_UNAVAILABLE`, `AUTHORITY_LOST`, `NO_SAFE_PRIMARY`, `NODE_NOT_IN_SYNC`, `NODE_DRAINING`, `UNSAFE_RECOVERY_REQUIRED`, `WRITE_OVERLOADED`, `ENCRYPTION_KEY_UNAVAILABLE`, `STORAGE_UNAVAILABLE`, `STORAGE_PENDING_LIMIT` |
| 507 | `DATABASE_SIZE_LIMIT` |

A code not listed defaults to 500, and an error carrying an explicit status uses it, which is how `authenticate` rejects with a status that it chooses. A `WRITE_OVERLOADED` response carries a `Retry-After` header in seconds, because the rejection is definite load shedding. `WRITER_WORKER_TIMEOUT` maps to 500 because its outcome is indeterminate. A coordinator-mode server that is not the current primary either forwards the write or rejects with `STALE_PRIMARY`, including the known primary endpoint as structured context when it has one.

A request body over `maxBodyBytes` is rejected with `413 PAYLOAD_TOO_LARGE` before it is fully buffered; an empty body fails with `400 EMPTY_BODY` and invalid JSON with `400 INVALID_JSON`.

---

## WebSocket Protocol (Normative)

A WebSocket connects at `/db/{id}` and supports queries, writes, and CDC subscriptions. The server decodes `{id}` as it does on the HTTP routes, and must answer an upgrade whose `{id}` an HTTP route refuses with `400 INVALID_REQUEST` once the `authenticate` hook accepts it.

### Subprotocol Negotiation

The server supports one subprotocol, the plain identifier `sirannon.v1`. It must select that identifier when an upgrade offers it, refuse an upgrade whose offer omits it with `400 UNSUPPORTED_SUBPROTOCOL`, and select none when an upgrade offers no subprotocol. A client that configures subprotocols must offer `sirannon.v1` ahead of them. The `authenticate` hook receives the whole offer as the `sec-websocket-protocol` header.

### Client Messages

```text
{ type: 'subscribe',   id, table, tables?, filter?, sinceSeq?, epoch?, deviceId?, schemaVersion?, stagedStream? }
{ type: 'subscribe',   id, name, args?, registryDigest? }        -- a live query
{ type: 'unsubscribe', id }
{ type: 'ack',         id, deviceId, seq }              -- see 08-device-sync.md
{ type: 'query',       id, sql, params?, readConcern?, shape?, maxRows?, maxBytes? }
{ type: 'query',       id, name, args?, readConcern? }
{ type: 'execute',     id, sql, params? }
{ type: 'execute',     id, name, args?, writeConcern? }
{ type: 'transaction', id, statements, writeConcern? }
{ type: 'batch',       id, sql, paramsBatch, writeConcern? }
{ type: 'load',        id, sql, paramsBatch, durability?, checkpoint? }
```

A `query` or an `execute` message carrying `name` runs the registered read or write of that name and carries no SQL, so `acceptSql` does not govern it. `args` follows the value encoding and resolves as it does on the HTTP routes, against the identity the `authenticate` hook returned for the upgrade request. A registered write replies with one result per statement.

The server applies the `readConcern` of a `query` message to the read it runs, and must fail an invalid `readConcern` with `INVALID_MESSAGE`.

### Server Messages

```text
{ type: 'subscribed',   id, seq?, epoch?, resync?, rows?, maxUnacknowledgedChanges? }
{ type: 'unsubscribed', id }
{ type: 'change',       id, event: { type, table, row, oldRow?, seq, timestamp, hlc?, origin?, rowId?, txId?, txEnd? } }
{ type: 'changes',      id, events: List<{ type, table, row, oldRow?, seq, timestamp, hlc?, origin?, rowId?, txId?, txEnd? }> }
{ type: 'live',         id, ops?, rows?, revalidating? }
{ type: 'result',       id, data }     -- data is a query, execute, transaction, batch, load, or ack response
{ type: 'error',        id, error: { code, message } }
```

Every client message carries a string `id` the server echoes to correlate the reply; for a subscription the `id` is the subscription identifier. `sinceSeq`, `seq`, and `ack.seq` are decimal strings so sequence numbers beyond the safe integer range survive JSON. Change-event `row` and `oldRow` follow the value encoding, and `rowId` identifies the changed row. `hlc`, `origin`, and `txId` carry the change's timestamp, origin node, and transaction when it is stamped, and `txEnd` is true on the last change of a transaction (see [Transaction Boundaries](#transaction-boundaries)). A `changes` message carries several events in ascending `seq` order, each holding the fields of a `change` event; the server sends it only on a subscription carrying `stagedStream: true`. The `deviceId`, `schemaVersion`, `stagedStream`, and `ack` fields drive device sync, and `subscribed` carries `maxUnacknowledgedChanges` on a subscription presenting a `deviceId` (see [08-device-sync.md](08-device-sync.md)).

A message is rejected with `INVALID_JSON` when it is not JSON, `INVALID_MESSAGE` when it is not an object or lacks a string `type` or `id`, and `UNKNOWN_TYPE` for an unrecognised type. A subscription needs a string `table`, or a `tables` array of 1 to 500 table names in place of it; `tables` and `stagedStream` each require a `deviceId`, and `stagedStream` must be a boolean. A duplicate `id` fails with `DUPLICATE_SUBSCRIPTION`, a read-only database with `READ_ONLY`, and an in-memory database with `CDC_UNSUPPORTED`. The server must invoke the `beforeSubscribe` hook of [02-core.md](02-core.md#hooks) once per table a subscribe message names, before it opens the subscription. The hook context carries the identity the `authenticate` hook returned for the upgrade, and the `deviceId` of a device-sync subscribe message. A hook that throws refuses the whole subscription.

### Transaction Boundaries

Every subscription marks the last change of each transaction with `txEnd`, so a consumer applies a whole transaction at once and never shows a state the database never held. Subscribing turns on write stamping for the database, because a change carries no `tx_id` until the server stamps it (see [08-device-sync.md](08-device-sync.md)).

The last change of a transaction is identifiable only once the following change arrives, so the server must hold one change per subscription and release it when a change of another transaction arrives or the poll reaches a transaction boundary. The held change is one change, whatever the size of the transaction. A poll ending part-way through a transaction is not a boundary, and the server must keep holding that change until the rest of the transaction arrives. A change carrying no `txId` forms a separate transaction, and the server must deliver it marked.

The server must apply the filter before the marker, so `txEnd` marks the last change to pass the filter rather than the last change of the transaction, and a transaction whose changes all fail the filter delivers nothing. Replayed history carries the same marker.

### Live Queries

A subscription naming a registered read is a live query. The server opens the live query of [02-core.md](02-core.md#live-queries) over the statement that read returns, answers `subscribed` with `rows`, and sends a `live` message for each later change to the result. The rows are part of `subscribed`. A separate read leaves a gap, because the server consumes changes between the two messages.

A `live` message carries exactly one of three fields. `ops` is a list of `{ op: 'insert' | 'update' | 'delete', index, row? }`, applied in order to the rows the client holds, and one message carries one transaction. `rows` replaces the held rows after a second read. `revalidating: true` states that a second read is running and that the held rows are the last complete answer.

A live subscription carries no `table`, `tables`, `filter`, `sinceSeq`, `epoch`, `deviceId`, or `schemaVersion`; a message carrying one must fail with `INVALID_MESSAGE`. The server holds the result, so a client resumes by subscribing again rather than from a cursor. `unsubscribe` closes the live query and drops its probe table. Row values follow the value encoding.

The server invokes no `beforeSubscribe` hook for a live subscription.

`registryDigest` echoes `registry.digest` from `GET /capabilities`. A server whose digest differs must fail with `REGISTRY_MISMATCH`. A client must then re-read `/capabilities` once and subscribe again with the digest it returns.

### Subscription Resumption

`sinceSeq` carries the highest `seq` the client has processed. When present, the server replays every retained change with a greater `seq` before delivering live events. `epoch` identifies the sequence space a cursor came from; the server reports it on `subscribed`, and a cursor presented with a different epoch forces a resync instead of a foreign replay. The `subscribed` message's `seq` is the sequence the subscription is live from; a client that has seen no change adopts it as its resume cursor. The server sets `resync: true` when `sinceSeq` fell below the retained history, exceeds the highest `seq` that the change log has assigned, or arrived with a foreign epoch. The server must also set `resync: true` when `sinceSeq` is above the `after` and below the `through` of a range in [`change_log_gaps`](03-replication.md#page-replication). When `sinceSeq` equals the `after` of a range, the server must resume from the `through` of that range. The server must close every connection to a database with 1011 when these rules require `resync: true` for the highest sequence that it has read for its subscribers. It must check this after a full copy replaces the node's database, with the epoch of the replaced database. From replication feature level 6, it must also check this at each read of the change log, before it sends the changes that it reads. A resynced subscription starts live from the `seq` that `subscribed` carries, so the server delivers every later change whatever value `sinceSeq` held, and the client must treat its prior state as stale and re-read the table.

### Backpressure and Limits

The server must close a connection that sends a message over `maxBodyBytes` with close code 1009 and the reason `PAYLOAD_TOO_LARGE`. When the transport refuses a message before the server reads it, the connection can end without a close frame. The server bounds each connection's outbound buffer by `maxWebSocketBackpressureBytes`; when the buffer already holds data and a send would push it past the bound, the server must close the connection with close code 4290. The server must accept a frame onto an empty buffer whatever its size, because the bound limits data that piles up behind a slow reader. A client that receives 4290 should reconnect and resume through subscription resumption. The server must answer the messages that arrive while it opens a connection's database, in the order that they arrive, once that database opens, and must close with 4290 a connection that sends more than 256 messages, or more than four times `maxBodyBytes`, before then. On a subscription presenting a `deviceId`, the server pauses delivery while the outbound buffer holds data and resumes from the change log once the buffer drains. On such a subscription the server delivers a transaction larger than the buffer across several sends. The server also closes with 1001 while shutting down (see [Closing the Server](#closing-the-server)), 1008 when the database is not found, closed, or the target resolves to none, 4401 or 4403 when the `authenticate` hook refuses the upgrade, and 4410 when it has deleted the device cursor of a subscribed device (see [08-device-sync.md](08-device-sync.md#live-pull)). When opening the database or resolving its target fails, the server must send an `error` message with the failure's code and then close with 1011. A client must not reconnect after 4401, 4403, or any code in the 4000-4099 range. The recommended idle timeout is 120 seconds with automatic ping/pong. The server paces a subscription presenting a `deviceId` by acknowledgements: it holds delivery once the highest sequence sent runs more than `maxUnacknowledgedChanges` ahead of that device's acknowledged cursor, and resumes on the next `ack`. The server must leave the sequences of every range in `change_log_gaps` out of that distance.

---

## Health Endpoints

`GET /health` returns `{ "status": "ok" }` while the process runs.

`GET /health/ready` returns database status and, when `getReplicationStatus` is configured, replication status:

```json
{
  "status": "ok",
  "databases": [ { "id": "orders", "readOnly": false, "closed": false } ],
  "replication": {
    "role": "primary", "writeForwarding": false, "peers": 2, "localSeq": "1547",
    "replicationGroupId": "orders-group", "primaryTerm": "42", "currentPrimary": "node-a",
    "coordinator": { "connected": true, "authority": true },
    "controller": { "state": "standby" },
    "inSyncReplicas": ["node-b", "node-c"], "laggingReplicas": [],
    "syncState": "ready", "healthReason": "in-sync",
    "readAvailability": "available", "writeAvailability": "available"
  }
}
```

`localSeq` and `primaryTerm` are stringified. `healthReason` is `NodeHealth.reason`, and `readAvailability` and `writeAvailability` are `available` when `NodeHealth` holds `canRead` and `canWrite` true. The readiness `status` is `NodeHealth.state`, with `healthy` reported as `ok`; a closed database reports `degraded` in place of `ok`.

With a `replicationNode`, the response also holds that node's status:

```text
ReplicationNodeStatus {
  nodeId:                 string
  connected:              boolean
  controller:             'active' | 'standby' | 'disabled'
  incompatibleController: boolean
  groups:                 Map<NodeHealth.state, number>   -- how many hosted groups report each state
}
```

The readiness `status` is then `unavailable` when `connected` is false or `incompatibleController` is true, and otherwise the first of `unavailable`, `failing_over`, `repairing`, `syncing`, and `degraded` whose count in `groups` is above 0, or the status above when every count is 0.

---

## CORS

When CORS is enabled the server answers preflight `OPTIONS` requests with `204 No Content` and the allow headers, and attaches `Access-Control-Allow-Origin` to responses. Defaults are origin `*`, methods `GET, POST, OPTIONS`, headers `Content-Type, Authorization`, and `Access-Control-Max-Age: 86400`. A string origin is echoed; a list origin is echoed only when the request origin is listed. When the resolved origin is not `*`, the response includes `Vary: Origin`.
