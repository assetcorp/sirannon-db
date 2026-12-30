# Sirannon Device Sync Specification

Device sync keeps an end-user device's local database and a server database in step, offline-first and bidirectional. A device pushes the writes that it makes to the server and pulls other writes live over a WebSocket, applying each side's changes through the same conflict resolvers replication uses. It is distinct from server-to-server replication ([03-replication.md](03-replication.md)): a device is not a replication peer, holds no primary authority, and syncs a whole database. The per-database file is the tenancy boundary, so every sync covers the whole file.

Device sync reuses the change log ([02-core.md](02-core.md#change-data-capture-cdc)), the HLC ([03-replication.md](03-replication.md#hybrid-logical-clock-hlc)), the conflict resolvers ([03-replication.md](03-replication.md#conflict-resolution)), the checksum canonicalisation ([03-replication.md](03-replication.md#checksum-normative)), and the tagged value encoding ([02-core.md](02-core.md#tagged-value-encoding-normative)).

---

## Device Identity and Persisted State

A device has a stable identity: a 32-character lowercase hexadecimal string, held in `_sirannon_meta` under `node_id` and generated once. The device keeps its sync cursors in `_sirannon_meta`:

| Key | Meaning |
|-----|---------|
| `node_id` | The device identity. |
| `hlc_clock` | The persisted HLC. |
| `stamp_floor_seq` | Highest local `seq` that the write paths have accounted for (see [Write-Time Stamping](#write-time-stamping)). |
| `device_sync_pushed_seq` | Highest local `seq` acknowledged by the server on push, stored as 0 when the first sync starts. |
| `device_sync_column_versions_seq` | Highest local `seq` whose column versions the implementation has recorded. |
| `device_sync_pull_seq` | Highest server `seq` applied locally. |
| `device_sync_pull_epoch` | The epoch the pull cursor belongs to. |
| `device_sync_resync_required` | Set when the server signals a resync, cleared when a snapshot completes. |
| `device_sync_snapshot_state` | Set to `loading` while a snapshot load runs, cleared on completion. |

---

## Write-Time Stamping

A CDC trigger writes a change with `node_id`, `tx_id`, and `hlc` empty; such a row is an unstamped local change. `_sirannon_meta` holds the stamp floor under `stamp_floor_seq`, the highest `seq` that the local write paths have accounted for, and a missing floor counts as 0. Every local write path stamps rows inside the transaction that it commits. To stamp a set of rows, a write path sets `node_id` to the device identity, `tx_id` to one fresh 32-hex transaction id, and `hlc` to one fresh timestamp on each of them. Before its first statement, the write path stamps every row above the floor that still holds an empty `node_id`: another process wrote those changes into the file, so they form one separate transaction, ordered before the write path's changes. Before it commits, the write path stamps the rows that it wrote, which are then the only rows above the floor with an empty `node_id`, and raises the floor to the highest `seq` in the change log. A write path that joins a transaction already open stamps nothing itself, so the open transaction stamps its rows. A migration stamps the changes of another process before its first statement in the same way, leaves the rows that it wrote unstamped, and raises the floor before it commits, because each device applies the registry's migrations itself (see [Live Pull](#live-pull)). The `node_id` column is the change's origin. This stamping is what lets a device read back only the writes that it made and lets the server suppress echoes.

---

## Applying Changes

`applyChanges(batch, resolver?)` on the database applies a batch of remote changes locally, defaulting to the LWW resolver. An implementation validates and applies the batch as follows:

- The recomputed checksum must match `batch.checksum`, or the batch fails with `BATCH_VALIDATION_ERROR`. Each non-DDL `table` must be a valid identifier, and one under the reserved `_sirannon` or `sqlite_` prefix fails with `BATCH_VALIDATION_ERROR`. In a batch that carries no DDL change, each `table` must exist on the receiving database, or the batch fails with `BATCH_VALIDATION_ERROR` before any write.
- A sequence is an integer from 0 to 9223372036854775807, the largest integer that SQLite stores, and `fromSeq` must not exceed `toSeq`; any other value fails the batch with `BATCH_VALIDATION_ERROR`. A batch can carry `changeSeqs`, the source sequence of each change, which must hold one strictly rising sequence per change, starting at `fromSeq` and ending at `toSeq`. In a batch without `changeSeqs`, the changes take consecutive sequences from `fromSeq` when the range holds exactly one sequence per change; otherwise the first change takes `fromSeq` and the last takes `toSeq`, and the other changes take none.
- An implementation skips the whole of a batch whose `toSeq` is at or below the highest already-applied sequence for its source. It skips each change whose sequence `_sirannon_applied_changes` records, so applying the same batch twice changes nothing. It records the sequences of each group's changes in `_sirannon_applied_changes` inside that group's transaction, and records no sequence that no change of the batch takes.
- An implementation groups changes by `txId` and applies each group in one transaction, which silences guarded triggers as [Triggers During Apply](03-replication.md#triggers-during-apply) requires. Before each apply it brings every trigger's guard in line with its watched tables, and the batch fails with `REPLICATION_ERROR` when a trigger writes to both watched and unwatched tables or has a body that it cannot read. It settles a change whose target row is absent against the HLC of that row's latest delete, and it passes a change whose row exists to the resolver (see [Conflict Resolution](03-replication.md#conflict-resolution) for both).
- A batch carrying `txContinues: true` ends part-way through its last transaction, and requires `changeSeqs`. An implementation holds that transaction's changes in `_sirannon_staged_push_changes` and applies none of them. When a later batch from the same source opens with more of that transaction, the implementation applies the held changes and the new ones in one transaction, records their sequences, and deletes the held rows. It deletes the held rows unapplied when the first change that it has yet to apply from that source belongs to another transaction. It skips a change that it already holds.
- After a group commits, an implementation stamps the rows that triggers produced while the applier wrote (those still holding an empty `node_id` above the pre-apply sequence) with the batch's `sourceNodeId` as origin and the highest applied `hlc`. Marking the origin as the source device is what makes the live pull suppress the echo back to that device.

`applyChanges` returns `ApplyResult { applied, skipped, conflicts }`. A change that the implementation holds for a continuing transaction counts in the result of the batch that completes the transaction.

```sql
CREATE TABLE _sirannon_staged_push_changes (
  source_node_id TEXT NOT NULL,
  source_seq     INTEGER NOT NULL,
  tx_id          TEXT NOT NULL,
  change         TEXT NOT NULL,
  PRIMARY KEY (source_node_id, source_seq)
)
```

`change` holds the change as JSON, with the values inside `primaryKey`, `newData`, and `oldData` under the [tagged value encoding](02-core.md#tagged-value-encoding-normative).

A device applies pulled changes from the live stream under the same rules, one `txId` group per transaction, with no checksum and no batch envelope, reading the group from the staging table of [Staged Pull](#staged-pull). It writes `device_sync_pull_seq` inside the group's transaction and records nothing in `_sirannon_applied_changes`.

---

## Push

A device sends the writes that it makes to the server.

```text
POST /db/{id}/changes
{ schemaVersion?, batch: {
    sourceNodeId, batchId, fromSeq, toSeq, hlcRange: { min, max },
    changes: [ { table, operation, rowId, primaryKey, hlc, txId, nodeId, newData, oldData, seq? } ],
    checksum, txContinues? } }
-> { applied, skipped, conflicts }
```

Sequences are decimal strings (`^\d{1,19}$`) from 0 to 9223372036854775807, and `fromSeq` must not exceed `toSeq`. `seq` is the change's sequence in the device's change log: either every change carries it or none does, and the values rise strictly from `fromSeq` to `toSeq`. `txContinues` is a boolean, and true requires `seq` on every change. The server decodes `seq` into `changeSeqs`. The checksum covers neither field, so a server that ignores them verifies the batch unchanged. A device sends `seq` on every change, and sets `txContinues: true` when the next change in its outbox belongs to the batch's last transaction. `batchId` is a non-empty string of at most 128 characters. A batch holds 1 to 1000 changes. `sourceNodeId` and every change's `nodeId` are 32-hex device ids and must be equal. Each `operation` is `insert`, `update`, or `delete`; the server rejects a DDL change, because the migration handshake is the only path for a schema change. Values inside `primaryKey`, `newData`, and `oldData` use the tagged value encoding. The server must refuse a value that is a JSON array, a JSON boolean, or a JSON object that is not a valid envelope. The server responds `400 INVALID_REQUEST` to any structural failure.

A server serves this route only while `acceptDeviceSync` is true (see [05-server.md](05-server.md#http-endpoints-normative)). Before it writes any row, the server must invoke the `beforePush` hook of [02-core.md](02-core.md#hooks) once for each table that the batch names, with `sourceNodeId` as the `deviceId` and the identity that the `authenticate` hook returned. The hook is where an implementation ties a device to the caller that owns it. A hook that throws refuses the whole batch with `403 HOOK_DENIED`.

The server must refuse a batch holding a change whose HLC wall time exceeds the server clock by more than 300,000 ms, with `400 DEVICE_CLOCK_AHEAD`, and must write none of that batch. A change stamped behind the server clock passes this check. An `hlc` that decodes to no wall time fails with `400 INVALID_REQUEST`.

After the hook, the clock check, and the schema gate (see [Migration Handshake](#migration-handshake)), the server applies the decoded batch through the execution target's `applyChanges`. A target without `applyChanges` responds `501 SYNC_UNSUPPORTED`.

---

## Device Cursors and Retention

The server tracks how far each device has acknowledged in `_sirannon_device_cursors`:

```sql
CREATE TABLE _sirannon_device_cursors (
  device_id  TEXT PRIMARY KEY,
  acked_seq  INTEGER NOT NULL DEFAULT 0,
  updated_at REAL NOT NULL
)
```

An acknowledgement upserts the cursor and moves `acked_seq` forward only (`max(current, incoming)`). An implementation bounds change-log retention so a device can still resume: the prune boundary is the minimum, across live devices, of the sequence immediately before each device's next unacknowledged foreign change (a change whose `node_id` differs from the device), or the current maximum sequence when the device has no foreign change ahead of its cursor. A device that only writes, and has acknowledged no foreign change, therefore pins retention no lower than the writes that it made. Every deletion of old changes applies that boundary, whichever part of an implementation starts it. The server deletes a device's cursor on any of three conditions: that device's last acknowledgement is older than the device-cursor retention window (default 2,592,000,000 ms, 30 days), the oldest change the cursor holds back is older than that window, or the changes the cursor holds back outnumber the configured maximum (default unlimited). A device whose cursor the server deleted must resync from a snapshot. [Change-Log Retention](02-core.md#change-log-retention) sets where a database takes both limits from.

- When a device resumes below its stored cursor, the server must keep each change after the resume position until it has sent that change.
- A device must keep each local change above `device_sync_pushed_seq` in its change log.
- Before an implementation deletes a change from a database that takes part in device sync, it must record the change's column versions.

---

## Live Pull

A device pulls other writes over the WebSocket subscription ([05-server.md](05-server.md#websocket-protocol-normative)), presenting its identity:

```text
{ type: 'subscribe', id, tables, sinceSeq?, epoch?, deviceId, schemaVersion?, stagedStream? }
```

A device subscribes once for its whole table set, so its changes arrive in one ascending stream and a transaction spanning tables stays contiguous. It resumes from the higher of `device_sync_pull_seq` and the highest sequence in `_sirannon_staged_changes`, on both a first subscribe and a reconnect.

`deviceId` is a 32-hex device id. The server must not deliver a change whose `origin` equals the subscribing `deviceId`, so a device receives none of the writes that it made back. The server must also withhold an unstamped change, which carries no origin and no timestamp; a device obtains those rows by applying the migration that wrote them. Resumption and the `resync` signal follow the WebSocket rules, and a `sinceSeq` sent with an epoch other than the current one forces a resync.

Each change carries `rowId`, `txId`, and `txEnd`. A device stages each change on arrival (see [Staged Pull](#staged-pull)). Once it has staged the change marked `txEnd`, it applies the group with its resolver and advances `device_sync_pull_seq` in the same transaction.

The device acknowledges what it holds durably so that the server advances the device cursor and prunes:

```text
{ type: 'ack', id, deviceId, seq }  ->  result { acked: true, seq }
```

`seq` is a decimal string. The acknowledgement upserts the device cursor monotonically. The server must send the `result` only after the transaction that writes the cursor commits, and it may write the acknowledgements of several devices in one transaction (recommended at most 5,000 per transaction, with at least 200 ms between the starts of two transactions). The server must fail an acknowledgement with `DATABASE_CLOSED` when the database closes before that write. A device acknowledges only a sequence it has committed, whether staged or applied, never the baseline cursor the subscription started from. It acknowledges on a debounce (recommended 2,000 ms), and immediately after a commit while more than half the delivery window is outstanding.

A server accepts an acknowledgement only for a device for which the same connection holds a subscription, and must fail every other acknowledgement with `DEVICE_NOT_SUBSCRIBED`. A device must hold its acknowledgements until the server confirms the subscription on the connection that carries it, and must send a refused acknowledgement again once it subscribes afresh.

When the server finds that it has deleted the cursor of a device whose subscription it already holds, on that device's next acknowledgement or on its next read of the change log for that subscription, it must close the connection with WebSocket close code 4410 and must deliver no further change on it. The device then subscribes again, and the resumption rules decide whether it resyncs.

The server holds delivery to a device once the highest sequence sent stands more than `maxUnacknowledgedChanges` (default 1,000) ahead of that device's acknowledged cursor, and resumes on the next acknowledgement. The server measures the window per transaction, so it still delivers a transaction larger than the window whole. On a subscription carrying `stagedStream`, the server measures the window per change and may pause delivery within a transaction. Held changes remain in the change log, and the server delivers them in order. The server reports the window on `subscribed` as `maxUnacknowledgedChanges`, and a device acknowledges immediately once it holds more than half of it.

---

## Staged Pull

A device stages every pulled change before applying it. The staging table is `_sirannon_staged_changes`:

```sql
CREATE TABLE _sirannon_staged_changes (
  seq        INTEGER PRIMARY KEY,
  table_name TEXT NOT NULL,
  operation  TEXT NOT NULL,
  row_id     TEXT NOT NULL,
  changed_at REAL NOT NULL,
  old_data   TEXT,
  new_data   TEXT,
  node_id    TEXT NOT NULL DEFAULT '',
  tx_id      TEXT NOT NULL DEFAULT '',
  hlc        TEXT NOT NULL DEFAULT '',
  tx_end     INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX idx__sirannon_staged_changes_tx_end ON _sirannon_staged_changes (tx_end, seq);
```

`seq`, `table_name`, `operation`, `row_id`, and `changed_at` carry the change's sequence, table, operation, row id, and timestamp. `changed_at` is seconds since the Unix epoch, matching the change-log column of the same name. `old_data` and `new_data` hold the row images as JSON under the [tagged value encoding](02-core.md#tagged-value-encoding-normative); `new_data` is null for a delete, and `old_data` is null when the change carries no previous image. `node_id`, `tx_id`, and `hlc` carry the change's origin, transaction, and HLC timestamp, each empty when the change carries none. `tx_end` is 1 on the change marked `txEnd` and 0 otherwise.

A device stages each received batch in one transaction, which commits before any acknowledgement covering those sequences. It applies each complete staged transaction in one local transaction that also writes `device_sync_pull_seq`, then deletes the staged rows at or below that sequence.

On open, a device deletes staged rows at or below `device_sync_pull_seq`, applies every complete staged transaction, and keeps an incomplete tail for the resumed subscription. A device that fails to apply during this recovery still opens the subscription, so that a device below the server schema version reaches the migration handshake.

A device that requires per-change pacing declares `stagedStream: true` on subscribe, and sends the field only to a server announcing `sync.staged-stream`. The server then packs several changes into each `changes` message (see [05-server.md](05-server.md#websocket-protocol-normative)). The number of changes per message is implementation-defined.

---

## Snapshot Download

A device replaces its whole database from a server snapshot. A device that has fallen too far behind to resume resyncs automatically. A device syncing for the first time requests its copy with `downloadSnapshot()`.

```text
POST /db/{id}/snapshot
-> { databaseId, startSeq, epoch, schema: List<ddl>, tables: [ { name, rowCount } ],
     migrations: [ { version, name, checksum } ] }

POST /db/{id}/snapshot/page
{ table, afterKey?, limit? }
-> { rows, checksum, done, nextKey }
```

The manifest reports `startSeq` (the current maximum change sequence, captured before any copy) and `epoch` as decimal strings, the schema DDL in foreign-key-dependency order, per-table row counts, and the applied migration rows. The server rejects an in-memory database with `400 SNAPSHOT_UNSUPPORTED`.

The server must invoke the `beforeSnapshot` hook of [02-core.md](02-core.md#hooks) once per table the manifest lists, and once for the table a page names, before it reads any row. A hook that throws refuses the request with `403 HOOK_DENIED`. A hook that refuses one table refuses the whole snapshot.

A page returns rows for one table using keyset pagination: `afterKey` is the last key of the previous page (1 to 16 values) and `nextKey` is the last key of this page (null when `done`). `limit` is 1 to 1000, defaulting to 500, and the server further trims a page to fit an 8 MiB byte cap. `checksum` is the lowercase SHA-256 hex digest of the canonical form of `rows` (the same canonicalisation as the batch checksum); the device verifies it and fails with `SNAPSHOT_CHECKSUM_MISMATCH` on a mismatch. The server must send and page the rows of a table without a primary key by the key that a first sync sends (see [Flow](03-replication.md#flow)).

The device applies the snapshot as a wipe-and-replace: it sets `device_sync_snapshot_state` to `loading`, turns foreign keys off, clears `_sirannon_staged_changes`, unwatches and drops the target tables in reverse dependency order, recreates the schema, inserts each table's pages, replaces its migration history and mirrors `user_version` (see [Migration Handshake](#migration-handshake)), sets the pull cursor to `startSeq` and `epoch`, then rewatches the tables, turns foreign keys on, and clears the state. A load interrupted before completion leaves the state set, so that a restart detects the incomplete copy and resumes the resync. While a load runs, every read and write on the database fails with `SNAPSHOT_IN_PROGRESS`; the device seeds that gate at open from the durable state marker.

Because the server captures `startSeq` before the copy and the device sets its pull cursor to it, the live pull replays every change after `startSeq` and so reconciles the writes made during the copy. The change log must therefore retain history back to `startSeq` for the copy's duration.

---

## Migration Handshake

A schema change must not go through `/changes`; a device applies migrations and the server serves them.

The schema version is the highest applied migration version (see [02-core.md](02-core.md#migrations)). A device carries `schemaVersion` on the push body and on the subscribe message, and the server treats a missing value as 0. The server gates on it:

- The server refuses a device version below the server's version with `MIGRATION_REQUIRED`.
- The server refuses a device version above the server's version with `SCHEMA_AHEAD`.

On push the refusal is `409` with `details { serverVersion }`; on subscribe the refusal carries the same code.

A device fetches the migrations it lacks:

```text
POST /db/{id}/migrations
{ after? }
-> { serverVersion, migrations: [ { version, name, checksum, up? } ] }
```

The server returns every applied migration row and attaches `up` SQL only for a row whose `version` is above `after`, whose stored `checksum` is present, and whose registry migration's SQL still hashes to that checksum. The checksum is the 64-bit FNV-1a hash of the up SQL with line endings normalised to `\n` and surrounding whitespace trimmed, as 16 lowercase hexadecimal digits. The server returns a migration whose `up` it cannot serve this way (a function migration, or a checksum that no longer matches) without SQL, and the device must resync from a snapshot to gain it. The device re-verifies each served `up` against its `checksum` before applying it through the migration runner, and applies the missing migrations in order.

A resync signal must not move the pull cursor. The device records `device_sync_resync_required` and leaves its cursor unchanged, so that a restart before the snapshot runs still detects the stale copy.

A device's registry must omit `rowExpiry`, which makes the device apply the Sirannon pragmas of [Row Expiry](02-core.md#row-expiry) without storing a rule.

A device whose applied history diverges from the server's (an overlapping version whose checksum differs, or a gap in the shared history) or that hits a baseline gap must resync from a snapshot. That resync is destructive, so the controller raises a resync-required signal to the application before the wipe.

---

## Capability Negotiation

```text
GET /capabilities  ->  { capabilities: List<string>, registry?: { digest: string } }
```

A device-sync server announces at least these capabilities, and device sync requires every one of them:

`sync.push`, `sync.echo-suppression`, `sync.ack`, `sync.resume`, `sync.snapshot`, `sync.migrations`, `sync.schema-gate`, `sync.stream-apply`.

`sync.stream-apply` covers the `rowId`, `txId`, and `txEnd` fields and the acknowledgement-paced delivery window. `sync.staged-stream` covers the `stagedStream` subscribe field, the `changes` message, and per-change window pacing; device sync does not require it, and a device omits `stagedStream` when a server does not announce it. A server announces further capabilities alongside these; see [05-server.md](05-server.md#registered-operations).

Before syncing, a client fetches `/capabilities`. A `404` (the server predates device sync) or a missing required capability fails with `SYNC_UNSUPPORTED`, naming the gap, so the client does not sync against a server whose WebSocket ignores the device-sync fields. When a server announces none of the required capabilities, device sync is off on that server, so the client fails with `DEVICE_SYNC_NOT_ACCEPTED`. A connection, timeout, or malformed-response failure is indeterminate; the client records it, continues in a degraded, offline-tolerant state, and still treats the server as capable.

---

## Device Sync Controller

The controller drives a device's sync loop.

```text
SyncControllerOptions {
  url, databaseId, tables,
  headers?, webSocketProtocols?, batchSize? (100), pushIntervalMs? (1000), ackIntervalMs? (2000),
  immediateAckAfterChanges?, maxPushRetryDelayMs? (30000), requestTimeout? (30000),
  autoResync? (true), snapshotRetryDelayMs? (5000), maxSnapshotRetryDelayMs? (300000),
  snapshotPageSize?, resolver?,
  onChange?, onStatusChange?, onResyncRequired?, onSnapshotProgress?, onSnapshotComplete?
}

SyncState = 'stopped' | 'starting' | 'running' | 'paused' | 'snapshotting'

SnapshotOutcome {
  ok:             boolean
  error:          { code, message } or null
  databaseUsable: boolean
  retrying:       boolean
}

SyncStatus {
  state:              SyncState
  deviceId:           string or null
  serverCapabilities: List<string> or null
  schemaVersion:      number or null
  pendingPushCount:   number
  lastPushedSeq:      number
  lastPulledSeq:      number or null
  pushCaughtUp:       boolean
  resyncRequired:     boolean
  lastError:          { code, message } or null
}
```

`headers` applies to the controller's HTTP requests and to the pull subscription's WebSocket upgrade in a runtime whose WebSocket carries a handshake header. A controller constructed with `headers`, no `webSocketProtocols`, and a runtime that carries none must fail at construction with `INVALID_ARGUMENT` and name `webSocketProtocols`.

`webSocketProtocols` applies to the pull subscription's WebSocket upgrade. A device carries a short-lived credential in `webSocketProtocols`. A controller that configures subprotocols must offer the `sirannon.v1` identifier ahead of them (see [05-server.md](05-server.md#subprotocol-negotiation)). A controller that configures none must offer no subprotocol. Each configured subprotocol is one or more of the characters a header token allows, and no two are equal; a controller given anything else must fail at construction with `INVALID_ARGUMENT`, name `webSocketProtocols`, and leave the value out of the message.

- **start** verifies server capabilities first and caches them; a `SYNC_UNSUPPORTED` or `DEVICE_SYNC_NOT_ACCEPTED` result aborts the start, while the controller records an indeterminate failure and continues degraded. It then reconciles the migration handshake, falling back to the local version when offline, opens the live pull, and starts the push loop. A pull that fails with `CONNECTION_ERROR` or `TIMEOUT` leaves the start complete and the state `running`; the controller records the failure and retries the pull.
- **reconnect** retries a failed pull after a wait that doubles with each consecutive failure up to the push cap, and draws each wait from the upper half of that value at random, so that devices recovering from one outage spread their retries. While the runtime reports the device offline, the controller attempts no push and no pull. When the runtime reports the network back, the controller retries both at once and resets both waits.
- **push** drains the outbox after the durable `device_sync_pushed_seq` cursor in batches (default 100), advancing the cursor and the retention boundary per batch; the controller backs off exponentially to a cap (default 30,000 ms) after a failure. A push refused with `MIGRATION_REQUIRED` reconciles migrations and retries.
- **pull** opens a separate WebSocket subscription with echo suppression, stages each change, applies each complete transaction with `resolver` (defaulting to LWW), commits `device_sync_pull_seq` with the group, persists `device_sync_pull_epoch`, and acknowledges the highest staged sequence. `immediateAckAfterChanges` overrides the count of outstanding changes that forces an acknowledgement ahead of the debounce, defaulting to half the window the server reported and to 500 when it reported none. A server resync signal marks a resync required and calls `onResyncRequired`.
- **auto-resync**, when enabled, schedules a snapshot download on a start with a pending load, on a server resync signal, and on a snapshot failure, backing off exponentially (the first retry immediate, then `snapshotRetryDelayMs` doubling to `maxSnapshotRetryDelayMs`).
- **pause** tears down the loops and persists cursors; **resume** restarts; **stop** tears down and persists.

`onChange` reports each pulled change after the controller commits it, including a change staged before a restart.

The controller reports the current `SyncStatus` through `onStatusChange` on a state change, on a push that advances the cursor, on an applied pull batch, on a resync becoming required, and on an error recorded or cleared. Every one of those reaches the listener, in the order it occurred. `pendingPushCount` can lag the rest of a reported status, because the controller counts the outbox on a separate schedule and raises a further status when that count changes.

The controller must not wait for what one of these callbacks returns. A throw or a failure from any of them must not stop the controller, and neither must it stop delivery to any other callback. The controller must drop each of those failures.

The controller calls `onResyncRequired` when a resync becomes required: the server signals one, the migration handshake returns `resync-required`, or a start finds one the device still owes. It calls `onSnapshotComplete` once a snapshot load ends and the state has settled, for an automatic resync and for a `downloadSnapshot()` call that the application makes. A failure after the wipe begins leaves the local database refusing reads and writes, so the outcome reports `databaseUsable` from the load marker of the device and `retrying` from whether the controller has scheduled another snapshot.
