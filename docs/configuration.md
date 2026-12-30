# Configuration reference

This page lists every option that the registry, the databases that it opens, the server, the client, the device sync controller, and the replication engine accept.

## `SirannonOptions`

| Option | Type | Required | Description |
| --- | --- | --- | --- |
| `driver` | `SQLiteDriver` | Yes | The SQLite driver adapter to use |
| `hooks` | `HookConfig` | No | Hooks that Sirannon calls around queries and connections, and before a subscription, a snapshot, or a device push |
| `metrics` | `MetricsConfig` | No | Callbacks for each statement's timing and row counts, for each database open and close, for each change event that Sirannon delivers to subscribers, and for a change log that Sirannon repeatedly fails to prune |
| `lifecycle` | `LifecycleConfig` | No | Auto-open resolver, idle timeout, max open databases |
| `migrations` | `MigrationSource` | No | Migration set, or a function returning it, applied to every writable database before it registers |
| `writerWorker` | `boolean \| WriterWorkerOptions` | No | Default writer-worker setting for every database this registry opens |
| `cdcRetention` | `number` | No | Default change-log retention in ms for every database this registry opens |
| `deviceCursorRetention` | `number` | No | Default device-cursor retention in ms for every database this registry opens |
| `maxChangesHeldForDevice` | `number` | No | Default limit on the changes that one device's cursor holds back, for every database this registry opens |
| `storageLimits` | `StorageLimits` | No | Limits that all the databases in object storage mode share; see [`StorageLimits`](#storagelimits) |

## `LifecycleConfig`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `autoOpen.resolver` | `(id: string) => { path, options? } \| undefined` | - | Resolves an unknown database ID to a file path, which is how a tenant opens on first access |
| `idleTimeout` | `number` | `0` | Milliseconds before an idle database closes; `0` disables the timer |
| `maxOpen` | `number` | `0` | Maximum databases open at once, evicting least-recently-used; `0` means unlimited |

`createTenantResolver` builds a resolver from a `basePath`, an optional file `extension`, and `defaultOptions` that it applies to every tenant that it opens. The resolver accepts a tenant ID made of lowercase letters, digits, underscores, and hyphens that starts with a letter or a digit, as long as the file name, extension included, fits in 255 characters. It returns `undefined` for any other ID. The rule excludes capital letters because on a file system that ignores case, such as the default one on macOS or Windows, `Acme.db` and `acme.db` name the same file. When another system identifies your tenants with IDs that hold capital letters, store a separate lowercase ID for each tenant, because `Acme` and `acme` both lowercase to `acme` and would then share one database.

## `DatabaseOptions`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `readOnly` | `boolean` | `false` | Open in read-only mode |
| `readPoolSize` | `number` | `4` | Most read connections; a writable database opens each one only when every open reader is busy |
| `connectionIdleTimeout` | `number` | `30_000` | How long, in ms, a database can go without a read before Sirannon closes its readers, and without a read or a write before it closes its writer, while subscriptions and devices stay connected; the next read, write, or file change opens a connection again. A database keeps its writer with `backups` or `writerWorker`, an in-memory or URI path, a running replication engine, or a backup copy or key change under way; a `PRAGMA` setting lasts until its connection closes, and `0` keeps every connection open |
| `walMode` | `boolean` | `true` | Enable WAL mode |
| `synchronous` | `'off' \| 'normal' \| 'full' \| 'extra'` | `'normal'` | Writer durability (`PRAGMA synchronous`); a bulk load restores this level when it finishes |
| `cdcPollInterval` | `number` | `50` | Shortest gap, in ms, between two reads of the change log; Sirannon reads the log after each write, including a write from another process that the driver reports, and reads it once per interval only when the driver cannot watch the file |
| `cdcRetention` | `number` | `3_600_000` | How long, in ms, Sirannon keeps a change in the change log, with or without a subscriber; a change stays for longer while a subscriber, a replica, or a device has yet to receive it, as the [core guide](core.md#change-log-retention) explains |
| `deviceCursorRetention` | `number` | `2_592_000_000` | How long, in ms, a device's cursor may hold changes back; Sirannon deletes the cursor once the device's last acknowledgement, or the oldest change that the cursor holds back, is older than this |
| `maxChangesHeldForDevice` | `number` | `0` | Most changes that one device's cursor may hold back; a device further behind resyncs from a snapshot, and `0` sets no limit |
| `writerWorker` | `boolean \| WriterWorkerOptions` | `false` | Run writes on a dedicated worker thread so that a disk flush never blocks the serving thread |
| `backups` | `BackupCycleOptions` | - | Captures full copies and later write-ahead log changes to a destination; see the [backups guide](backups.md) |
| `encryption` | `EncryptionOptions` | - | `{ key }`, where `key` returns the 32-byte key under which Sirannon keeps the file, its log, and its backups as ciphertext; see the [encryption guide](encryption.md) |
| `storage` | `StorageOptions` | - | Keeps the whole database in object storage and the pages in use on disk; see [`StorageOptions`](#storageoptions) and the [object storage guide](object-storage.md) |

`WriterWorkerOptions` accepts `maxPendingWrites` (in-flight writes before the server sheds load), `writeTimeoutMs` (per-operation deadline), and `maxRestarts` (respawns allowed after the worker crashes).

## `StorageOptions`

Pass these options as `storage` to `open`, `changeStorage`, or `restoreBackup`. An option outside its range fails with `INVALID_STORAGE`.

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `store` | `PageStore` | required | Your functions that write, read, list, and delete the pieces of the database in the store |
| `name` | `string` | the database ID | Name of the database in the store; `restoreBackup` requires it |
| `confirmWrites` | `'disk' \| 'store'` | `'disk'` | Whether a write returns once the local disk holds it or once the store holds it |
| `cacheBytes` | `number` | `268_435_456` | Most bytes of uploaded pages that Sirannon keeps on disk for this database |
| `maxPendingBytes` | `number` | `1_073_741_824` | Most bytes that can wait on disk for an upload before a write fails with `STORAGE_PENDING_LIMIT` |
| `uploadPendingBytes` | `number` | half of `maxPendingBytes` | Waiting bytes at which Sirannon starts an upload before the interval passes; at most `maxPendingBytes` |
| `uploadIntervalMs` | `number` | `10_000` | Longest that a write waits, in ms, before Sirannon starts its upload |
| `uploadOnClose` | `boolean` | `true` | Whether a close uploads the waiting writes before it returns; with `false`, the registry uploads them once `uploadIntervalMs` passes |
| `requestTimeoutMs` | `number` | `30_000` | Longest that one request to the store can take, in ms |

## `StorageLimits`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `cacheBytes` | `number` | `10_737_418_240` | Most bytes of uploaded pages on disk for all databases, including closed ones |
| `maxPendingBytes` | `number` | `10_737_418_240` | Most bytes that can wait on disk for an upload across all databases |
| `parallelRequests` | `number` | `256` | Most requests to the store at one time |
| `readThreads` | `number` | `16` | Threads that execute reads, each of which waits while Sirannon fetches a page; at most `1024` |

## Driver options

### `BetterSqlite3Options`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `busyTimeout` | `number` | `5_000` | Milliseconds that SQLite waits for a database lock before it returns a busy error |
| `vfsExtensionPath` | `string` | Platform package, when installed | Path to a compiled streaming-backup extension |
| `rowCounts` | `boolean` | `false` | Opens through `@delali/sirannon-sqlite` and reports rows read and written through query metrics |
| `sqliteBindingPath` | `string` | Platform package, when installed | Path to a native binding built against Sirannon's SQLite; the driver reads it when `rowCounts` or `encryption` is on |
| `encryption` | `boolean` | `false` | Opens through Sirannon's encrypting SQLite build, so a database can take an encryption key |
| `objectStorage` | `boolean` | `false` | Opens through `@delali/sirannon-sqlite`, so a database can take the `storage` option |

### `NodeSqliteOptions`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `busyTimeout` | `number` | `5_000` | Milliseconds that SQLite waits for a database lock before it returns a busy error |
| `vfsExtensionPath` | `string` | Platform package, when installed | Path to a compiled streaming-backup extension |

### `BunSqliteOptions`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `busyTimeout` | `number` | `5_000` | Milliseconds that SQLite waits for a database lock before it returns a busy error |

### `WaSqliteOptions`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `vfs` | `'IDBBatchAtomicVFS' \| 'AccessHandlePoolVFS'` | `'IDBBatchAtomicVFS'` | Virtual file system that stores the database in the browser |

`expoSqlite()` takes no driver options.

## `BackupCycleOptions`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `destination` | `BackupDestination` | required | Storage functions for the full copy, change pieces, and chain records |
| `intervalMs` | `number` | `60_000` | Milliseconds between scheduled captures; `0` disables scheduled turns after the cycle's first turn |
| `fullCopyIntervalMs` | `number` | `86_400_000` | Age of a chain in milliseconds before the cycle starts a new chain with a full copy |
| `chainName` | `string` | `'sirannon-backup-chain'` | Name under which the destination stores the chain list |
| `namePrefix` | `string` | `'sirannon-backup'` | Prefix for backup file names at the destination |
| `pieceBytes` | `number` | `16_777_216` | Size of each complete destination piece in bytes |
| `fingerprint` | `boolean` | `true` | Whether Sirannon records a SHA-256 fingerprint for each backup |
| `stagingDir` | `string` | `<database path>-backup` | Directory that holds a capture before Sirannon sends it |
| `pagesPerStep` | `number` | `256` | Pages that SQLite copies in one step of a full copy |
| `restartLimit` | `number` | `3` | Restarts from page one that Sirannon allows before it fails a full copy |
| `stallTimeoutMs` | `number` | `30_000` | Milliseconds without a completed copy step before Sirannon fails the copy; `0` removes the timer |
| `destinationTimeoutMs` | `number` | `600_000` | Milliseconds that one destination call may take; `0` removes the deadline |
| `maxUncapturedLogBytes` | `number` | unlimited | Write-ahead log size at which Sirannon breaks the chain and checkpoints the log after a turn captures nothing |
| `noProgressStepLimit` | `number` | `256` | Copy steps without a newly copied page before Sirannon fails the copy |
| `replicationGroup` | `BackupGroupSource` | - | Supplies this node's identity and the eligible members of its replication group |
| `preferredNode` | `BackupNodePreference` | `'replica'` | Selects the replica, primary, or named node that takes backups for a replication group |
| `onRun` | `(report: BackupRunReport) => void` | - | Receives each completed backup report |
| `onProgress` | `(progress: BackupProgress) => void` | - | Receives each copy step and stored piece |
| `onSkip` | `(skip: BackupSkip) => void` | - | Receives each turn that this node skips |
| `onError` | `(error: Error) => void` | - | Receives each capture, transfer, or checkpoint failure |

## `QueryOptions`

You pass these options per call to `query`, `execute`, `executeBatch`, and a registered operation.

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `readConcern` | `{ level: 'local' \| 'majority' \| 'linearizable' }` | - | How current the read must be; the replication engine enforces it in coordinator mode and ignores it in static mode |
| `writeConcern` | `{ level, timeoutMs? }` | local commit in static mode, `'majority'` in coordinator mode | How many nodes must acknowledge the write; `timeoutMs` defaults to `5_000` |
| `localPagesOnly` | `boolean` | `false` | Whether a read of a database in object storage mode uses only the pages on disk; it fails with `STORAGE_PAGE_ABSENT` when it needs another page |

## `BulkLoadOptions`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `durability` | `'off' \| 'normal'` | `'off'` | Durability in force during the load; `'off'` suits a load starting from nothing, `'normal'` keeps WAL corruption safety |
| `checkpoint` | `boolean` | `true` | Whether the load ends with a WAL checkpoint; set it false on every batch but the last of a multi-batch import |

## `LiveQueryOptions`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `rereadJitterMs` | `number` | `25` | Upper bound on the random delay before a second read starts |
| `maxTransactionChanges` | `number` | `10_000` | Buffered changes in one transaction before the query stops applying them and reads a second time |

Both options apply only to a local `db.live`. A remote subscription has no options, so the server opens the query with these defaults.

`UseLiveQueryOptions` in the React entry adds `enabled`, which keeps the query closed while it is `false`.

## `ServerOptions`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `host` | `string` | `'127.0.0.1'` | Bind address |
| `port` | `number` | `9876` | Listen port |
| `cors` | `boolean \| CorsOptions` | `false` | CORS configuration |
| `maxBodyBytes` | `number` | `1_048_576` | Maximum HTTP body and WebSocket message size; a positive integer no larger than `4_294_967_295` |
| `maxWebSocketBackpressureBytes` | `number` | larger of `16_777_216` and `maxBodyBytes` | Bytes buffered per connection before the server closes it, so that the client reconnects and resumes with no frame lost |
| `cdcRetentionMs` | `number` | `3_600_000` | How long, in ms, each database that this server serves keeps a change in the change log, which bounds how far back `sinceSeq` can resume; the `cdcRetention` option of the registry or of a database overrides this, the longest window applies when several servers serve one registry, and the window goes on applying after the server closes, as the [core guide](core.md#change-log-retention) explains |
| `deviceCursorRetentionMs` | `number` | `2_592_000_000` | How long, 30 days by default, a device's cursor may hold changes back before the server deletes it; that device then resyncs from a snapshot, and the `deviceCursorRetention` option of a database overrides this |
| `maxChangesHeldForDevice` | `number` | `0` | Most changes that one device's cursor may hold back before the server drops it; `0` sets no limit, and the database option of the same name overrides this |
| `maxUnacknowledgedChanges` | `number` | `1_000` | How far past its acknowledged sequence a device may get before delivery pauses; the server still delivers a larger transaction whole |
| `authenticate` | `AuthenticateHook<Identity>` | - | Runs before every database route and WebSocket upgrade; returns the caller identity, throws `RequestDeniedError` to refuse |
| `operations` | `OperationRegistry<Identity>` | - | Reads and writes that this server serves by name, keyed by database ID |
| `sharedOperations` | `DatabaseOperations<Identity>` | - | Reads and writes that this server serves by name on every database, including a database that the registry opens after the server starts; for a name in both sets, the server uses the entry for that database in `operations` |
| `acceptSql` | `boolean` | `false` | Whether the server accepts SQL statements over the network |
| `acceptBackupRestore` | `boolean` | `false` | Whether the server rebuilds a database from its backups over the network |
| `acceptEncryptionChange` | `boolean` | `false` | Whether the server encrypts a database, changes its key, or removes encryption over the network; with it on, the server refuses to start unless you also set `authenticate` and `encryptionKeys` |
| `encryptionKeys` | `(databaseId: string, keyRef: string) => EncryptionKey \| Promise<EncryptionKey>` | - | Returns the key that a `keyRef` in an encryption request refers to, so that no key crosses the network |
| `acceptDeviceSync` | `boolean` | `false` | Whether the server serves device sync; with it on, the server refuses to start unless you also set `authenticate` |
| `resolveExecutionTarget` | `ServerExecutionTargetResolver` | - | Resolves the target that executes each database's statements, which is how replication enforces authority |
| `getReplicationStatus` | `() => ReplicationStatusInfo \| null` | - | Feeds `GET /health/ready` with replication state |
| `getClusterStatus` | `(databaseId: string) => ClusterStatusInfo \| null` | - | Feeds `GET /db/{id}/cluster` with routing metadata |
| `authorizeClusterStatus` | `ClusterStatusAuthorizer` | - | Your check for whether a request may read cluster status, which names every node address |

## `ClientOptions`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `transport` | `'websocket' \| 'http'` | `'websocket'` | Transport protocol |
| `headers` | `Record<string, string>` | - | Custom headers for HTTP requests, and for the WebSocket upgrade under Node and Bun; a browser client that sets it without `webSocketProtocols` on the WebSocket transport fails with `INVALID_ARGUMENT` |
| `webSocketProtocols` | `string \| string[]` | - | Subprotocols offered during the upgrade, which is how a browser sends a credential; the client offers `sirannon.v1` ahead of them and the server selects that identifier |
| `credentials` | `'omit' \| 'same-origin' \| 'include'` | `'omit'` | Whether a browser sends cookies with HTTP requests; choose another mode only when your `authenticate` hook reads a session cookie, and note that a browser sends cookies with the WebSocket upgrade whatever this says |
| `autoReconnect` | `boolean` | `true` | Reconnect on WebSocket disconnect |
| `reconnectInterval` | `number` | `1000` | Reconnect delay in ms |
| `requestTimeout` | `number` | `30_000` | Per-request timeout in ms on the WebSocket transport; raise it for large writes, or set `0` to wait indefinitely |

## `TopologyAwareClientOptions`

`TopologyAwareClient` from `@delali/sirannon-db/client/topology` accepts these options alongside every `ClientOptions` field. `SirannonClient` refuses each of these with `INVALID_ARGUMENT`.

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `endpoints` | `string[]` | - | Starter list that coordinator mode queries for routing metadata |
| `primary` | `string` | - | Primary endpoint used directly in static mode |
| `replicas` | `string[]` | - | Replica endpoints used directly in static mode |
| `readPreference` | `'primary' \| 'replica' \| 'nearest'` | `'primary'` | Which node serves a read |
| `discovery` | `'static' \| 'coordinator'` | `'static'` | Whether routing comes from your configuration or from `GET /db/{id}/cluster` |
| `readConcern` | `'local' \| 'majority' \| 'linearizable'` | `'majority'` in coordinator mode | Client-wide read concern applied to node selection |

## `LoadAllOptions`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `batchSize` | `number` | `1_000` | Rows per request; each batch must fit under the server's `maxBodyBytes` |
| `durability` | `'off' \| 'normal'` | `'off'` | Durability in force on the server while each batch loads |

## `SyncControllerOptions`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `url` | `string` | required | Server base URL |
| `databaseId` | `string` | required | Database to sync against |
| `tables` | `readonly string[]` | required | Tables that the device syncs |
| `headers` | `Record<string, string>` | - | Headers sent on push, snapshot, and migration requests, and on the pull upgrade under Node and Bun; a browser device that sets it without `webSocketProtocols` fails with `INVALID_ARGUMENT` |
| `webSocketProtocols` | `string \| string[]` | - | Subprotocols offered on the pull upgrade, which is how a browser device sends a credential; the controller offers `sirannon.v1` ahead of them |
| `credentials` | `'omit' \| 'same-origin' \| 'include'` | `'omit'` | Whether a browser sends cookies with push, snapshot, capability, and migration requests |
| `batchSize` | `number` | `100` | Changes per push request |
| `pushIntervalMs` | `number` | `1_000` | Push loop interval, also the base for retry backoff |
| `ackIntervalMs` | `number` | `2_000` | Interval at which the device acknowledges applied changes |
| `maxPushRetryDelayMs` | `number` | `30_000` | Ceiling for push and pull retry backoff |
| `requestTimeout` | `number` | `30_000` | HTTP request timeout in ms |
| `autoResync` | `boolean` | `true` | Download a snapshot on start, on a server resync signal, and after a failed download |
| `snapshotRetryDelayMs` | `number` | `5_000` | First delay before retrying a failed snapshot |
| `maxSnapshotRetryDelayMs` | `number` | `300_000` | Ceiling for snapshot retry backoff |
| `snapshotPageSize` | `number` | `500` | Rows per snapshot page |
| `immediateAckAfterChanges` | `number` | half the server's window | Outstanding changes that trigger an immediate acknowledgement |
| `resolver` | `ConflictResolver \| ((table: string) => ConflictResolver)` | `LWWResolver` | Conflict resolution for pulled changes |
| `onChange` | `(event: ChangeEvent) => void` | - | Called for each pulled change after it commits locally |
| `onStatusChange` | `(status: SyncStatus) => void` | - | Called with the device's status on a state change, a push, an applied pull batch, a required resync, and an error recorded or cleared; `pendingPushCount` can lag the rest of the status |
| `onResyncRequired` | `() => void` | - | Called before a snapshot replaces local data |
| `onSnapshotProgress` | `(progress: SnapshotProgress) => void` | - | Table and row progress during a snapshot |
| `onSnapshotComplete` | `(outcome: SnapshotOutcome) => void` | - | Called once a snapshot load ends, with whether the local database is usable again |

## `SnapshotDownloadOptions`

`downloadDatabaseSnapshot(db.deviceSync(), options)` accepts these options and copies a server database into a local one outside a `SyncController`.

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `url` | `string` | required | Server base URL |
| `databaseId` | `string` | required | Database to copy |
| `headers` | `Record<string, string>` | - | Headers sent on the manifest and page requests |
| `credentials` | `'omit' \| 'same-origin' \| 'include'` | `'omit'` | Whether a browser sends cookies with the manifest and page requests |
| `pageSize` | `number` | `500` | Rows per snapshot page |
| `requestTimeoutMs` | `number` | `30_000` | Per-request timeout in ms |
| `onProgress` | `(progress: SnapshotProgress) => void` | - | Table and row progress during the copy |

## `ReplicationOptions`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `nodeId` | `string` | auto-generated in static mode | Unique node identifier; coordinator mode requires a stable, persisted value |
| `topology` | `Topology` | required | `PrimaryReplicaTopology` |
| `transport` | `ReplicationTransport` | required | Transport for inter-node communication |
| `transportConfig` | `TransportConfig` | `{}` | Peer endpoints and transport metadata; coordinator mode refuses `endpoints` with `TOPOLOGY_ERROR` |
| `writeForwarding` | `boolean` | `false` | Forward writes from replicas to the primary |
| `defaultConflictResolver` | `ConflictResolver` | `LWWResolver` | Default conflict resolution strategy |
| `conflictResolvers` | `Record<string, ConflictResolver>` | - | Per-table conflict resolution overrides |
| `batchSize` | `number` | `100` | Changes per replication batch |
| `batchIntervalMs` | `number` | `100` | Sender loop interval in ms |
| `maxClockDriftMs` | `number` | `60000` | How far, in ms, the newest timestamp in an incoming batch can run ahead of this node's clock before this node rejects the batch; an older batch passes whatever its age |
| `maxPendingBatches` | `number` | `10` | In-flight batches per peer before backpressure |
| `maxBatchChanges` | `number` | `1000` | Maximum accepted changes in one inbound batch |
| `ackTimeoutMs` | `number` | `5000` | Replication batch ack timeout |
| `initialSync` | `boolean` | `true` | Pull a full snapshot when joining a cluster |
| `syncBatchSize` | `number` | `10000` | Rows per sync batch during first sync |
| `maxConcurrentSyncs` | `number` | `2` | Maximum simultaneous sync sessions on the source |
| `maxSyncDurationMs` | `number` | `1800000` | Source aborts sync after this duration |
| `maxSyncLagBeforeReady` | `number` | `100` | Catch-up lag threshold, in sequences, to reach ready |
| `syncAckTimeoutMs` | `number` | `30000` | Per-batch ack timeout during sync |
| `catchUpDeadlineMs` | `number` | `600000` | Maximum time in catch-up before transitioning to ready; on a static primary, also how long the primary keeps its change log for a replica that needs a change that the primary has already deleted |
| `maxCopyBytesPerSecond` | `number` | No limit | Most bytes per second that the primary sends each replica in a full page copy |
| `maxCompactionBytesPerSecond` | `number` | `67108864` | Most bytes per second that a live compaction writes to the primary's new file and sends each replica |
| `resumeFromSeq` | `bigint` | - | Start replication from a specific sequence (out-of-band sync) |
| `snapshotConnectionFactory` | `() => Promise<SQLiteConnection>` | - | Factory for read-only connections used during sync serving |
| `changeTracker` | `ChangeTracker` | - | CDC trigger manager, required for first sync |
| `flowControl` | `{ maxLagSeconds?, onLagExceeded? }` | - | Replication lag monitoring callbacks |
| `onBeforeForwardedQuery` | `(sql, params?) => void` | - | Validation hook called before the primary executes each forwarded statement |
| `coordinator` | `CoordinatorModeConfig` | - | Enables coordinator-backed authority and failover |

## `CoordinatorModeConfig`

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `clusterId` | `string` | required | Coordinator namespace for the cluster |
| `groupId` | `string` | required | Replication group containing copies of one database |
| `endpoint` | `string` | - | Application endpoint advertised for client discovery |
| `replicationEndpoint` | `string` | - | Replication address that the other members dial, published in this node's session |
| `votingDataBearingNodeIds` | `string[]` | - | Voter set used to create an unregistered group and calculate write concerns |
| `coordinator` | `ClusterCoordinator` | required | Coordinator adapter, such as the etcd adapter |
| `sessionTtlMs` | `number` | `10000` | Node-session lease lifetime, above 1000, and how long a controller that takes the lease waits for a primary's session before it promotes a replica |
| `controller` | `boolean \| CoordinatorControllerConfig` | enabled | Enables the controller loop or configures its lease holder, TTL, and tick interval |
| `compatibility` | `CoordinatorCompatibilityMetadata` | - | Package, specification, and protocol versions checked before promotion |

`CoordinatorControllerConfig` accepts `enabled`, `holderId`, `leaseTtlMs` (default 10,000 ms), and `tickIntervalMs` (default 1,000 ms).

## `EtcdClusterCoordinatorOptions`

`createEtcdCoordinator` from `@delali/sirannon-db/replication/coordinator/etcd` accepts these options.

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `hosts` | `string \| string[]` | required | etcd endpoints; each must use `https` unless you set `allowInsecure` |
| `keyPrefix` | `string` | required | Key namespace that this cluster writes under |
| `credentials` | etcd credentials | - | Root certificate, private key, and certificate chain for mutual TLS |
| `auth` | etcd auth | - | Username and password authentication |
| `grpcOptions` | `Record<string, unknown>` | - | Options passed through to the etcd gRPC channel |
| `dialTimeoutMs` | `number` | the etcd client's default | Connection timeout in ms |
| `defaultCallTimeoutMs` | `number` | - | Deadline applied to each coordinator call in ms |
| `allowInsecure` | `boolean` | `false` | Allows plain-`http` endpoints; use it in tests only |
| `onWatcherError` | `(error: Error) => void` | - | Called when a coordinator watcher fails, and on each failed try to reopen a watch after etcd cancels it or after the client reaches a restored or new etcd cluster |

## `TransportConfig`

| Option | Type | Description |
| --- | --- | --- |
| `endpoints` | `string[]` | Peer addresses used to establish replication connections in static mode; coordinator mode refuses it |
| `localRole` | `'primary' \| 'replica'` | Local topology role; `ReplicationEngine` supplies this value |
| `groupId` | `string` | Replication group carried in coordinator-mode handshakes |
| `primaryTerm` | `bigint` | Current fencing term, supplied from coordinator state |
| `protocolVersion` | `string` | Replication protocol version advertised to peers |
| `metadata` | `Record<string, unknown>` | Optional custom transport metadata |

`ReplicationEngine.start()` fills in role, group, term, and protocol version. Set them yourself only when you use a `ReplicationTransport` without the engine.

## `GrpcReplicationOptions`

`GrpcReplicationTransport` from `@delali/sirannon-db/transport/grpc` accepts these options.

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `host` | `string` | `'0.0.0.0'` | Address this node listens on for replication traffic. A host name binds every address that it resolves to, and the node refuses to start when one of them fails to bind |
| `port` | `number` | `0` | Listen port; `0` takes an ephemeral one |
| `tlsCert` | `string` | - | Path to this node's certificate |
| `tlsKey` | `string` | - | Path to this node's private key |
| `tlsCaCert` | `string` | - | Path to the certificate authority that signs every peer |
| `insecure` | `boolean` | `false` | Runs without TLS; use it in local development only |
| `forwardDeadlineMs` | `number` | `30_000` | Deadline in ms for a write forwarded to the primary |
