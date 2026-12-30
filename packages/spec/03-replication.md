# Sirannon Replication Specification

Each group must accept writes through one primary.

- A hosted group at feature level 6 or higher must use [page replication](#page-replication) for commits and full copies.
- Other groups must use [batches of changes](#batches-normative-wire-format) and [table snapshots](#first-sync) except for the [upgrade snapshot](09-failover.md#page-replication).
- Servers must continue to exchange row changes with [devices](08-device-sync.md).

Sirannon supports two authority modes:

- **Static mode.** The primary and replicas are configured outside the engine. Static mode has no Sirannon-owned automatic failover.
- **Coordinator mode.** A linearisable cluster coordinator owns primary authority, node liveness, safe promotion, client routing metadata, and fail-closed write behaviour. [09-failover.md](09-failover.md) defines coordinator mode.

Conflict resolvers are batch-application primitives; a receiver uses one when an incoming change targets a row that already exists locally. They do not grant multi-writer authority and do not make failover safe.

---

## Hybrid Logical Clock (HLC)

Each node keeps one HLC that orders events causally without relying on synchronised wall clocks.

```text
HLC { wallMs: number, logical: number (0 to 65535), nodeId: string }
```

### Encoded Format (Normative)

```text
{wallMs_hex}-{logical_hex}-{nodeId}
```

`wallMs_hex` is 12 zero-padded hexadecimal digits of the wall-clock milliseconds; `logical_hex` is 4 zero-padded hexadecimal digits of the logical counter; `nodeId` is the node identifier, which may contain hyphens. All implementations must produce and parse this encoding. The encoded string orders by plain lexicographic comparison, which preserves causal order.

### Operations

```text
now():
  physical = currentTimeMillis()
  if physical > wallMs: wallMs = physical; logical = 0
  else:                 logical = logical + 1
  if logical > 65535: fail with REPLICATION_ERROR (HLC overflow)
  return encode(wallMs, logical, nodeId)

receive(remote):
  r = decode(remote)
  physical = currentTimeMillis()
  if physical > max(wallMs, r.wallMs): wallMs = physical; logical = 0
  else if r.wallMs > wallMs:           wallMs = r.wallMs; logical = r.logical + 1
  else if wallMs > r.wallMs:           logical = logical + 1
  else:                                logical = max(logical, r.logical) + 1
  if logical > 65535: fail with REPLICATION_ERROR (HLC overflow)
  return encode(wallMs, logical, nodeId)

compare(a, b): lexicographic string comparison, returns -1, 0, or 1
decode(s):     split on '-'; needs at least 3 parts; nodeId is every part from the third onward
```

The clock is persisted in `_sirannon_meta` under `hlc_clock`. On start, a node seeds its clock from the persisted value and from the highest `hlc` observed in the change log, the [column versions](#column-versions), and the [history base](09-failover.md#history-reconciliation), so it never moves backwards. See [test-vectors/hlc.json](test-vectors/hlc.json).

---

## Replication Tables

Replication uses the shared change log (`_sirannon_changes`, see [02-core.md](02-core.md#change-log)) plus these tables:

```sql
CREATE TABLE _sirannon_peer_state (
  peer_node_id      TEXT PRIMARY KEY,
  last_acked_seq    INTEGER NOT NULL DEFAULT 0,
  last_received_hlc TEXT NOT NULL DEFAULT '',
  updated_at        REAL NOT NULL
);

CREATE TABLE _sirannon_applied_changes (   -- idempotency ledger
  source_node_id TEXT NOT NULL,
  source_seq     INTEGER NOT NULL,
  applied_at     REAL NOT NULL,
  PRIMARY KEY (source_node_id, source_seq)
);

CREATE TABLE _sirannon_version_names (     -- tables, columns, and nodes that the versions refer to
  id       INTEGER PRIMARY KEY AUTOINCREMENT,
  kind     TEXT NOT NULL CHECK (kind IN ('table', 'column', 'node')),
  table_id INTEGER NOT NULL DEFAULT 0,     -- the table that holds the column, or the id of a retired node name
  name     TEXT NOT NULL,
  UNIQUE (kind, table_id, name)
);

CREATE TABLE _sirannon_versions (          -- HLC of each row, of its latest delete, and of each column that differs
  table_id       INTEGER NOT NULL,
  row_id         TEXT NOT NULL,
  column_id      INTEGER NOT NULL,         -- 0 for the row entry, -1 for the delete entry
  hlc            BLOB NOT NULL,            -- wallMs in 6 bytes, then logical in 2, both big-endian
  hlc_node_id    INTEGER NOT NULL,         -- the nodeId of the HLC
  node_id        INTEGER NOT NULL,         -- the node that made the write
  last_column_id INTEGER NOT NULL,         -- the last column that the row entry covers, and 0 in every other entry
  PRIMARY KEY (table_id, row_id, column_id)
) WITHOUT ROWID;

CREATE TABLE _sirannon_sync_state (        -- first-sync progress
  table_name     TEXT PRIMARY KEY,
  status         TEXT NOT NULL DEFAULT 'pending',
  row_count      INTEGER NOT NULL DEFAULT 0,
  pk_hash        TEXT NOT NULL DEFAULT '',
  snapshot_seq   INTEGER,
  source_peer_id TEXT,
  started_at     REAL,
  completed_at   REAL,
  request_id     TEXT
);

CREATE TABLE _sirannon_rolled_back_changes (   -- history changes that the node undid
  id                  INTEGER PRIMARY KEY AUTOINCREMENT,
  seq                 INTEGER NOT NULL UNIQUE,
  rolled_back_at      REAL NOT NULL,
  rolled_back_in_term TEXT NOT NULL,
  table_name          TEXT NOT NULL,
  operation           TEXT NOT NULL,
  row_id              TEXT NOT NULL,
  old_data            TEXT,
  new_data            TEXT,
  node_id             TEXT NOT NULL,
  tx_id               TEXT NOT NULL,
  hlc                 TEXT NOT NULL,
  compared_with_primary INTEGER NOT NULL
);

CREATE TABLE _sirannon_trigger_silence (   -- holds its row only inside an apply transaction
  silenced INTEGER PRIMARY KEY CHECK (silenced = 1)
);
```

`_sirannon_rolled_back_changes` keeps a copy of each history change that the node undid or replaced when it reconciled its history in coordinator mode (see [History Reconciliation](09-failover.md#history-reconciliation)). Each row copies the change's `seq`, `table_name`, `operation`, `row_id`, `old_data`, `new_data`, `node_id`, `tx_id`, and `hlc` from `_sirannon_changes`, together with the time and the primary term of the reconciliation. `compared_with_primary` is 1 when the node compared its history with the primary's and found that the primary lacked the change, and 0 when the primary no longer kept the history to compare against, so that the primary can also hold the change. A node keeps one row for each `seq`, raises `compared_with_primary` to 1 when a later comparison finds the same change, and keeps the rows until an operator deletes them. From feature level 6, a node must keep these rows in a store local to the node and outside the replicated database, and must move the rows of `_sirannon_rolled_back_changes` into that store before it installs the level 6 snapshot.

A node reads its outgoing batch from `_sirannon_changes` where `seq > afterSeq` and `node_id = localNodeId`. In coordinator mode it reads every stamped change whose `node_id` is `localNodeId` or the ID of a voting data-bearing node of its group, so that the history which earlier primaries wrote reaches every replica. It records applied remote changes in `_sirannon_applied_changes` for deduplication and merges each remote HLC into its clock through `receive`. In coordinator mode a node also records in `_sirannon_changes` each replicated schema change that it applies, stamped with the sending node's ID and the change's `txId` and HLC, so that its history holds every schema change that it can later send as primary.

### Column Versions

The version of a column is the HLC and the node ID of its last write.

- When a write gives at least half of the columns of a row the same version, a node must record that version as the row entry of that row.
- A node must keep a column entry only for a column whose version differs from the row entry.
- The `last_column_id` of a row entry must be at least the `id` of every column that shares the version of that entry.
- A column without a column entry has the version of the row entry when its `id` is at most `last_column_id`, and otherwise it has no version.
- When a column has no version and its `id` is at most `last_column_id`, a node must record a column entry with an empty `hlc` for it.
- A write that gives every column of a row the same version must leave no column entry for that row.
- A node must assign each `id` of `_sirannon_version_names` to one name only.
- A node must record the version of the latest delete of a row as the delete entry of that row.
- When a node removes a row's delete from the change log, it must delete each column version of that row with a lower `hlc`.
- A node must store an HLC in any form other than the output of `encode` as text in `hlc`.
- A node must return the same HLC and node ID that it recorded for each column.
- When compaction finds a node name to which no version refers, it must retire that name by setting `table_id` to its `id`.
- A new version must refer to a node name whose `table_id` is 0.
- Compaction must delete a retired name once no version refers to it.

**Earlier layout**

`_sirannon_column_versions (table_name, row_id, column_name, hlc, node_id)` is the earlier layout, with one entry for each column and an empty `column_name` for a delete.

- Below feature level 7, a group with page replication must keep its column versions in the earlier layout.
- Before a node creates a group with page replication below level 7 or prepares an upgrade to level 6, it must restore the earlier layout in the snapshot.
- The primary of a group at level 7 must convert the earlier layout to `_sirannon_versions`, and so must the writer of every database without page replication.
- Before the first row, the writer must rename the earlier table to `_sirannon_earlier_column_versions` and create a read-only view with the name and the columns of the earlier layout.
- The view must return every version in both tables.
- The writer must convert the rows in bounded transactions and accept other writes between them.
- A write to a row in the earlier layout must convert that row in the same transaction.
- A node must read each row's versions from the table that holds them.
- After the last row, the writer must drop `_sirannon_earlier_column_versions`.

---

## Primary-Replica Topology

```text
canWrite():                 role == 'primary'
shouldReplicateTo(peer):    role == 'primary' and peer.role == 'replica'
shouldAcceptFrom(peer):     role == 'replica' and peer.role == 'primary'
```

- Only a primary writes. A replica rejects a direct write with `TOPOLOGY_ERROR` in static mode and `STALE_PRIMARY` in coordinator mode.
- Replication flows one way, primary to replicas. A replica accepts batches only from a primary.
- In coordinator mode, a node with local role `primary` may write only while it also holds current authority for the group and primary term.
- Under normal operation no conflicts occur, because writes serialise through one node.

---

## Conflict Resolution

A resolver produces the outcome when an incoming change targets a row that already exists on the receiving node. The batch applier must apply the changes of one incoming transaction in `seq` order, its schema changes among them, so that a later change of a transaction always wins over an earlier one whatever the node ids. A change that targets a row which an earlier change of the same incoming transaction inserted, updated, merged, or deleted takes no resolver: a delete deletes the row, an update writes each column whose value in `newData` differs from its value in `oldData`, and an insert writes every column of `newData`. The batch applier invokes the resolver during normal replication and first-sync catch-up. All three resolvers are normative and must produce identical results across languages. A resolver that throws fails the batch with `CONFLICT_ERROR`, which carries the change's `table` and `rowId` and keeps the resolver's error as its cause. See [test-vectors/conflict-resolution.json](test-vectors/conflict-resolution.json).

```text
ConflictContext { table, rowId, localChange or null, remoteChange, localHlc or null, remoteHlc }
ConflictResolution { action: 'accept_remote' | 'keep_local' | 'merge', mergedData? }
```

The local HLC for a row is the highest `hlc` among its [column versions](#column-versions) and its delete entry, or, absent any, the highest `hlc` in the change log for it.

The delete entry of a row holds the `hlc` and `node_id` of the latest delete applied to that row, whether local or remote. The batch applier settles a change against an absent row without a resolver, by the highest `hlc` among the row's column versions and its delete entry. A delete writes its HLC to that entry when the entry holds a lower HLC or none, and counts as applied. An insert or an update whose HLC is equal to or above that value inserts the row from `newData`, and one below it is skipped. When the row has no entry, an insert inserts the row and an update is skipped.

**Key changes.** An update whose `oldData` and `newData` hold different primary keys moves its row to the new key, and its `rowId` is the new key's.

- The batch applier must first settle the update at the old key, with the old key's `rowId`, under the rules above.
- Unless another row with the new key's `rowId` holds the new key, the update must also pass the absent-row rule for an insert at that `rowId`.
- When another row holds the new key and no earlier change of the transaction wrote it, the resolver must also run against that row, with that row's `rowId`.
- A row that a resolver returns must hold the old key or the new key, or the batch fails with `BATCH_VALIDATION_ERROR`.
- A `merge` at the new key sets the values of a settled row that holds the new key.
- The batch applier must write a settled row that holds the new key over any other row there.
- The batch applier must write a settled row that holds the old key at the old key.
- When the row moves, the batch applier must keep only a delete entry, at the update's `hlc` and `nodeId`, for the old key's `rowId` and the replaced row's `rowId` wherever they differ from the new key's.
- The batch applier must record the update's `hlc` and `nodeId` for each column of the row under the `rowId` of the key that the row holds.
- The batch applier must skip the whole change when any rule above skips the update.

When a delete has no `oldData`, the batch applier must identify its row by `primaryKey`.

**Tables without a primary key.** A receiver must find, insert, update, and delete a row of such a table by the `rowid` in `rowId`.

- The receiver must refer to the `rowid` by the first of `rowid`, `oid`, and `_rowid_` that the table leaves free as a column name.
- A `rowId` that is not a decimal integer in the signed 64-bit range, with an optional leading `-` and no leading zero, fails the batch with `BATCH_VALIDATION_ERROR`.
- A table that declares all three names uses its column named `rowid` as the key.

**LWW (last-writer-wins), the default.**

```text
if localHlc is null: return accept_remote
c = compare(remoteHlc, localHlc)
if c > 0: return accept_remote
if c < 0: return keep_local
if remoteChange.operation == 'delete': return accept_remote
if remoteChange.nodeId > localChange.nodeId: return accept_remote else keep_local
```

LWW compares a delete by its HLC like any other change, so a delete wins over a concurrent update only when its HLC is the higher. Two equal HLCs come from one transaction of one node, so a remote delete wins against an equal local HLC.

**PrimaryWins.** Constructed with the primary node ID.

```text
if remoteChange.nodeId == primaryNodeId: return accept_remote
if localChange.nodeId == primaryNodeId:  return keep_local
return LWW(ctx)
```

**FieldMerge.** Merges non-overlapping column changes; the per-column HLC resolves an overlap. For a delete, FieldMerge must return LWW(ctx).

```text
versions = columnVersions(table, rowId)
if versions is empty: return LWW(ctx)
localChanged  = columns where localData[col]  != oldData[col]
remoteChanged = columns where remoteData[col] != oldData[col]
overlap       = localChanged intersect remoteChanged
merged = copy of localData
for col in remoteChanged not in overlap: merged[col] = remoteData[col]
for col in overlap:
  if compare(remoteHlc, versions[col].hlc) > 0: merged[col] = remoteData[col]
  else if equal and remoteChange.nodeId > versions[col].nodeId: merged[col] = remoteData[col]
return merge(merged)
```

After a `merge`, the batch applier must keep the version of each column that keeps its stored value, unless the update changes the column to that same value. For every other column, the batch applier must record the update's version when it is higher than the column's version.

---

## Page Replication

- The primary must perform every write to the shared database, including [device cursor updates and pruning](08-device-sync.md#device-cursors-and-retention).
- Each node must keep its identity, peer progress, sync state, and rollback history outside the shared image.
- Each node must protect local copies of row data with the database's encryption.
- The primary must persist a unique ID with each commit, even when the change-log sequence stays the same.
- The first page commit of a group must store a [clock](#hybrid-logical-clock-hlc) at or past the latest timestamp in the file, so that a later primary can start from that clock without a read of every column version.
- For a full copy, the primary must send one committed snapshot with its commit ID.
- For each subsequent commit, the primary must send the previous ID and the final contents of each changed page in one [page transfer](04-transport.md#page-transfers).
- The primary must preserve the database's encryption on every page.
- The replica must verify the page format, encryption settings, and key before it accepts a snapshot.
- The primary must allow the replica `maxSyncDurationMs` to confirm installation after the last part of a full copy.
- A node must restart the `maxSyncDurationMs` deadline after each block of pages that it installs or verifies for a full copy.
- The replica must accept pages only from the group's current primary under the same term and live connection through installation.
- The replica must match each snapshot to its active request or [live compaction](09-failover.md#live-compaction).
- For a new commit, the replica must match `previous_id` and `page_size` to its installed database.
- The replica must reject a new commit that reuses an ID or lowers the change-log sequence.
- The replica must install the verified pages, final file size, commit ID, and highest assigned change-log sequence atomically.
- The replica must install pages without replaying SQL, firing triggers, or resolving conflicts, including during first sync.
- Each node must flush the complete commit to durable storage before it acknowledges the commit.
- The replica must also make the commit visible to new readers before it acknowledges it.
- For an exact retry, the replica must report its installed position without applying the commit twice.
- On a gap, the replica must report its last committed position.
- The primary must resend missing commits or require a [full copy](09-failover.md#page-replication).
- The primary must apply the [sender limits](#sender-loop) and [replica lag limit](09-failover.md#in-sync-set-and-promotion) to each commit in order.
- The primary must enforce each write's [write concern](#write-concern) against the commit that contains it.
- For `all`, the primary must also meet the `majority` requirement.
- On promotion, the new primary must advance its [clock](#hybrid-logical-clock-hlc) past the latest timestamp in the installed history before it accepts writes.
- Before a primary records its first change of a term, it must skip a range of change-log sequences in the same transaction, unless the database records that term for the same group and coordinator's store.
- The primary must compute the range as follows, where `recordedTerm` is 1 when the database records no term:

```text
after   = highestAssignedSeq
terms   = max(1, term - recordedTerm)
through = max(after, previousDurabilityPointSeq) + terms * 2^32 + randomInteger(0, 2^28 - 1)
```

- The primary must raise the highest assigned sequence to `through`, so that the next change takes the sequence above it.
- In term 1, a primary whose database records no term must record the term and skip no range.
- The primary must record the term and its ranges in `_sirannon_meta` under `change_log_gaps`, in the transaction that skips the range.
- The value must be a JSON object that holds `term` as a decimal string, `group` as the coordinator's store ID and the page snapshot ID joined by `/`, and `gaps` as an array of `{ after, through }` in ascending order, with both sequences as decimal strings.
- The primary must keep each range until it deletes a change above that range.

## Batches (Normative Wire Format)

```text
ReplicationBatch {
  sourceNodeId: string
  batchId:      string          -- "{nodeId}-{fromSeq}-{toSeq}"
  groupId?:     string
  primaryTerm?: number
  afterSeq?:    number          -- the sequence that the sender read the batch after
  fromSeq:      number
  toSeq:        number
  hlcRange:     { min: string, max: string }
  changes:      List<ReplicationChange>
  checksum:     string
  changeSeqs?:  List<number>    -- the sequence of each change, in order
  txContinues?: boolean         -- the change after the last one belongs to the same transaction
}

ReplicationChange {
  table:         string
  operation:     'insert' | 'update' | 'delete' | 'ddl' | 'migration'
  rowId:         string
  primaryKey:    Map<string, any>
  hlc:           string
  txId:          string
  nodeId:        string
  newData:       Map<string, any> or null
  oldData:       Map<string, any> or null
  ddlStatement?: string
}

ReplicationAck { batchId: string, groupId?, primaryTerm?, ackedSeq: number, nodeId: string, copyRequestId?, historyTerm?, commitId?, commitVersion?, commitStoreId? }
```

A batch holds at most 1000 changes (normative); a sender splits larger sets. A sender sets `afterSeq` to the sequence from which it read the batch, which is the `lastSentSeq` of the peer at that moment; a node that predates the field leaves it out, and a receiver skips the `afterSeq` check for a batch without it. `groupId` and `primaryTerm` are required in coordinator mode and absent or ignored in static mode; a coordinator-mode receiver rejects a batch or acknowledgement whose term does not match its current view with `STALE_PRIMARY`. In coordinator mode `copyRequestId` names the last full copy that the sender completed, and a node that has completed none, or that predates the field, leaves it out (see [History Reconciliation](09-failover.md#history-reconciliation)). A replica must set `historyTerm` only on a position report that it sends before it reconciles its history (see [History Reconciliation](09-failover.md#history-reconciliation)).

### Transactions Across Batches

In static mode, and in coordinator mode from feature level 4, a sender may split one transaction across consecutive batches.

- A sender must set `txContinues` on a batch whose last change shares its `txId` with the next change.
- A sender must set `changeSeqs` only on a batch that sets `txContinues` or whose sequences are not contiguous.
- In coordinator mode, a receiver must refuse `txContinues` below feature level 4 with `BATCH_VALIDATION_ERROR`.
- A receiver must apply the batches of a split transaction in one database transaction and commit it with the batch that holds its last change.
- Each continuation must come from the same sender and carry an `afterSeq` no higher than the receiver's last staged sequence, and in coordinator mode it must also have the same term.
- A receiver must skip each change of a continuation at or below its last staged sequence, and the first change above it must have the open `txId`.
- When a continuation holds only changes at or below that sequence, the receiver must acknowledge the batch and keep the transaction open.
- A receiver must roll the open transaction back on a continuation outside these rules, or when the receiver loses the sender's stream, the group, or the term.
- For a continuation outside these rules, the receiver must also fail the batch with `BATCH_VALIDATION_ERROR` and send its last committed sequence as a `ReplicationAck` with an empty `batchId`.
- A receiver must acknowledge each staged batch with its last committed sequence, and the sender must free that pending batch without advancing `lastAckedSeq`.
- Only a committed sequence counts towards a write concern.
- In static mode, an operator must upgrade every replica before the primary (see [DDL Safety](#ddl-safety)).

### Checksum (Normative)

The checksum is the lowercase SHA-256 hex digest of the canonical form of the `changes` list. Canonicalisation is transport-independent, computed over decoded native values:

- null is `null`; a boolean is `true` or `false`; a string is its JSON string.
- An integer or a 64-bit integer is `{"__sint":"<decimal>"}`; a finite non-integer number is its JSON number; a non-finite number is `null`.
- A byte array is `{"__blob":"<base64>"}`.
- An array is its elements canonicalised in order.
- An object lists its keys sorted ascending, skips keys whose value is absent, and renders each as `"key":value`.

This canonical form is distinct from the [tagged value encoding](02-core.md#tagged-value-encoding-normative) used on the JSON wire. Both sender and receiver compute and compare the checksum; a mismatch fails with `BATCH_VALIDATION_ERROR`.

---

## Replication Engine

A replication engine must register with its database when it starts and unregister when it stops, so that the database can refuse an operation that would replace the file under the engine's writer connection. A replication engine that starts while its database runs a key change must fail with `ENCRYPTION_CHANGE_IN_PROGRESS`, and one that starts while its database runs a compaction must fail with `COMPACTION_IN_PROGRESS`.

### Configuration and Defaults

| Parameter | Default | Normative |
|-----------|---------|-----------|
| `batchSize` | 100 | No |
| `batchIntervalMs` | 100 | No |
| `maxPendingBatches` | 10 | No |
| `maxBatchChanges` | 1000 | Yes |
| `maxChangeBytes` | 67,108,864 | No |
| `maxClockDriftMs` | 60,000 | Yes |
| `ackTimeoutMs` | 5,000 | Yes |
| `initialSync` | true | No |
| `syncBatchSize` | 10,000 | No |
| `maxConcurrentSyncs` | 2 | No |
| `maxSyncDurationMs` | 1,800,000 | No |
| `maxSyncLagBeforeReady` | 100 | No |
| `syncAckTimeoutMs` | 30,000 | No |
| `catchUpDeadlineMs` | 600,000 | No |
| `maxCopyBytesPerSecond` | No limit | Yes |
| `maxCompactionBytesPerSecond` | 67,108,864 | Yes |
| `coordinator.sessionTtlMs` | 10,000 | Yes |
| `coordinator.maxReplicaLagMs` | 1,000 | Yes |
| `coordinator.controller` (enabled) | true | Yes |
| `coordinator.controller.leaseTtlMs` | 10,000 | Yes |
| `coordinator.controller.tickIntervalMs` | 1,000 | No |

`maxChangeBytes` caps the encoded size of one change and must be a whole number from 1 to 2,147,418,111, or the engine fails with `REPLICATION_ERROR`. A primary must roll back a write that produces a larger change with `REPLICATION_ERROR`. A node must refuse with the same code to start a group that copies rows if the file holds a row over the cap. A node that copies pages must apply the cap only to new changes. A group's cap must not exceed its host node's cap.

`maxCopyBytesPerSecond` and `maxCompactionBytesPerSecond` must each be a whole number from 1. A primary must send no more than `maxCopyBytesPerSecond` bytes per second to each replica in a full page copy, and a [live compaction](09-failover.md#live-compaction) must write no more than `maxCompactionBytesPerSecond` bytes per second to the primary's new file and send no more than that rate to each replica.

Static mode generates a `nodeId` when none is given; coordinator mode requires a stable persisted `nodeId` and rejects a configuration without one. The `snapshotThreshold` field is reserved and has no run-time effect.

When a start fails, an implementation must leave the engine stopped, release whatever that start took, and report the failure to its caller, so that a later start opens the transport afresh.

### Writer Connection

- An engine must write through its database's writer or through a writer connection that the caller supplies, and it must hold a separate writer lock on a supplied connection.
- An implementation must offer an engine that writes through its database's writer, and with `writerWorker` on, that engine's commits must execute on the writer worker.

### Grouped Commits

- The primary must commit concurrent writes in groups.
- A write must join the open group only when it sets no `executionTimeoutMs`, holds at least one statement, and holds only statements that [Group Commit](02-core.md#group-commit) groups.
- `execute`, `executeBatch`, `executeTransaction`, and a forwarded write must be able to join a group.
- Every other write, including a `transaction` callback, must commit alone and close the open group.
- A group holds at most 1000 statements (recommended), and a write that would pass that limit must start the next group whatever its size.
- The primary must give each write in a group a separate `txId` and change-log sequences.
- The primary must return each write's result only after the group commits, and then wait for that write's write concern against that write's sequence.
- When a write fails with `QUERY_ERROR`, `FORBIDDEN_SQL`, `REPLICATION_ERROR`, or `DATABASE_SIZE_LIMIT`, the primary must roll the group back, fail that write, and commit each other write in a separate transaction.
- When a write fails with any other error, the primary must fail every write of the group with that error.
- When the commit fails and the rollback succeeds, the primary must commit each write in a separate transaction.
- When the commit fails and the rollback fails, the primary must fail every write of the group and retry none of them.
- While `PRAGMA defer_foreign_keys` is on or a table declares a `DEFERRABLE` constraint, the primary must commit each write in a separate transaction.

### Retryable writes

- An application that uses `executeOnce` must restrict writes to the replicated `write_receipts` table to trusted code and keep each receipt until the last possible retry.
- The application must supply a stable caller scope and a unique request ID per write, each a non-blank string of at most 1,024 UTF-8 bytes.
- The coordinator-mode primary must commit the statement and its receipt in one transaction or roll both back.
- The primary must identify a receipt by database, caller scope, and request ID.
- For a matching receipt, the primary must return the original change count and last inserted row ID without repeating the statement.
- The primary must reject reuse of the key with different SQL or bound values, including their types, with `INVALID_REQUEST`.
- The primary must confirm each call, including a retry, at `majority` by default or `all` on request.
- The primary must reject `local` and nested calls with `INVALID_REQUEST`.

### Sender Loop

- The sender must start a pass when a commit raises the local sequence or an acknowledgement frees a slot for a connected peer that is behind.
- The sender must also start a pass every `batchIntervalMs`, except that a hosted sender may suspend polling while it has nothing to send or confirm.
- The sender must serialise passes and start another pass after any signal during a pass.
- The sender must follow the topology's choice of peers, except in coordinator mode, where only the primary with authority must send to every other group member.
- For each eligible peer, the sender must retransmit expired batches from the earliest missing sequence before it sends later changes.
- The sender must send from `lastSentSeq` until it reaches `maxPendingBatches`, exhausts the log, or the transport blocks.
- A hosted sender must measure `ackTimeoutMs` from the time the transport accepts the batch.

### Change-Log Holds

[Change-Log Retention](02-core.md#change-log-retention) must keep these changes for other nodes:

- A primary must keep each change that a replica has yet to confirm, once that replica is connected or has confirmed a position, and each change that an unfinished sync has to send after its copy.
- A coordinator-mode primary must keep no change for a faulted member, and must keep its whole log while a member that is in sync, live, or connected has confirmed no position.
- A coordinator-mode replica must keep no change for another node, and must delete changes only while it is connected to a primary whose history it has reconciled.
- From feature level 6, only the primary must delete changes, and it must keep none for a replica.
- A database that holds a replication group's history must keep that history while its engine is stopped, until the database records a change without the group.
- Before a coordinator-mode node below feature level 6 deletes history, it must record the last deleted transaction as its [history base](09-failover.md#history-reconciliation).

In static mode, a node must store the highest sequence that it has deleted from its changes in `_sirannon_meta` under `replication_static_log`, as the JSON object `{ nodeId, deletedThrough }` with `deletedThrough` as a decimal string and with `nodeId` null until an engine first starts on the file. It must store the IDs of the nodes that once sent it changes and now replicate from it under `replication_former_source_replicas`, as a JSON array.

When a static-mode replica needs a deleted change:

- The primary must send that replica no changes, and must send it a batch with an empty `changes` list and `afterSeq`, `fromSeq`, and `toSeq` equal to `deletedThrough`, at most once per `ackTimeoutMs` on one connection.
- A receiver that has applied the sender's log up to `toSeq` or further must answer with its applied sequence in a `ReplicationAck` with an empty `batchId`.
- Any other receiver must take a full copy when it is a replica with `initialSync` on, and must otherwise report a `ReplicationError`.
- The primary must keep the changes that follow the replica's copy for up to `catchUpDeadlineMs` while the replica has confirmed no position at or above `deletedThrough`, and must keep none for it after that.

### Batch Reception

A receiver accepts a batch only while it is `ready` or `catching-up`, and it processes the batches from one sender one at a time, in the order in which they arrive. The receiver checks that `sourceNodeId` matches the sending peer, that the peer is known, that static-mode topology allows the sender, that the coordinator term is current, that `changes` does not exceed `maxBatchChanges`, and that the wall-clock milliseconds of `hlcRange.max` are no more than `maxClockDriftMs` ahead of the local physical clock. A batch whose `hlcRange.max` is earlier than the local physical clock passes the clock check whatever its age. In coordinator mode a replica that has not reconciled its history with the history of the batch's term discards the batch without applying or acknowledging it and starts that reconciliation, while a repairing node that is copying processes the batch, and a faulted node or a repairing node that has not finished its full copy discards it (see [History Reconciliation](09-failover.md#history-reconciliation)). When `afterSeq` exceeds the highest sequence that the receiver has applied from the sender, the receiver discards the batch without applying it and sends that applied sequence as a `ReplicationAck` with an empty `batchId`. A static-mode receiver must answer a batch with an empty `changes` list as [Change-Log Holds](#change-log-holds) requires, whatever its `afterSeq`. Otherwise the receiver applies the batch, prunes tables dropped by replicated DDL, records the applied sequence, and returns a `ReplicationAck`.

- A receiver without a custom conflict resolver may apply a batch in one SQLite transaction when the batch holds more than one whole transaction and no schema change or migration.
- The receiver must apply each transaction separately when a table declares a foreign key.
- When that shared apply fails, the receiver must roll it back and apply each transaction separately.
- Each transaction must keep a separate `txId` in a shared apply.

### Write Concern

After a local commit the engine can wait for acknowledgements.

- `local`: return after the local commit.
- `majority`: in static mode the engine waits for `floor(connectedPeers / 2) + 1` peers; in coordinator mode the engine waits until every node in the in-sync set holds the write, counting its local commit, and acknowledges the write only while the voters that the coordinator records in the set, counting the primary, are a majority of the voters (see [In-Sync Set and Promotion](09-failover.md#in-sync-set-and-promotion)).
- `all`: static mode waits for all connected peers; coordinator mode waits for all configured voting nodes that are not drained.

A concern not met within the timeout (default 5,000 ms) fails with `WRITE_CONCERN_ERROR`. A `majority` or `all` write whose transaction changed a row of a table without change-capture triggers, directly or through a trigger or a foreign-key action, must fail with `WRITE_CONCERN_ERROR` once it commits, without waiting for acknowledgements. When a write states no concern, static mode returns after the local commit and coordinator mode uses `majority`. A coordinator-mode `majority` write remains durable across automatic failover when only the failed primary is lost and an eligible in-sync replica remains; `local` is an explicit opt-in and is not failover-safe.

### Read Concern

Read concern is enforced in coordinator mode; static mode ignores it.

- `local`: read local state, which a later failover may roll back.
- `majority`: the node must be in the in-sync set and not draining or repairing.
- `linearizable`: read from the current primary after it proves live authority for the term.

A read concern that cannot be met fails rather than returning a weaker result.

---

## Write Forwarding

When `writeForwarding` is enabled on a replica, `execute`, `executeBatch`, and an `executeTransaction` call that holds at least one statement forward to the primary instead of being rejected; `transaction` is never forwarded and fails with `TOPOLOGY_ERROR` on a non-writable node. The forwarder targets the connected primary (in coordinator mode, the current primary for the group) and sends the statements under the current `groupId` and `primaryTerm`; a receiver that no longer holds the term rejects with `STALE_PRIMARY`. With no primary reachable, forwarding fails with `TOPOLOGY_ERROR`. A replica must fail a write that sets a valid `executionTimeoutMs` with `EXECUTION_TIMEOUT_UNSUPPORTED` before it forwards the write. The forwarder sends the caller's write concern with the statements, and the primary waits for that concern, or for the default that the primary sets when the caller states none, before it replies (see [Write Concern](#write-concern)).

```text
ForwardedTransaction       { statements: List<{ sql, params? }>, requestId, groupId?, primaryTerm?, writeConcern? }
ForwardedTransactionResult { results: List<{ changes, lastInsertRowId }>, requestId, groupId?, primaryTerm? }
```

---

## Peer Tracking

```text
PeerState {
  nodeId:          string
  lastAckedSeq:    number
  lastSentSeq:     number
  lastReceivedHlc: string
  connected:       boolean
  pendingBatches:  number
  inFlightBatches: List<{ batchId, fromSeq, toSeq, sentAt }>
}
```

An acknowledgement advances `lastAckedSeq`, drops in-flight batches up to the acked sequence, and decrements `pendingBatches`. Applying a batch from a peer raises that peer's `lastReceivedHlc` to the batch's `hlcRange.max`. An in-flight batch older than `ackTimeoutMs` is expired, and `lastSentSeq` rewinds to the lost batch's start so retransmission resumes there.

On connecting to the node it replicates from, a node that is `ready` or `catching-up` sends its applied sequence for that node's stream as a `ReplicationAck` with an empty `batchId`. An acknowledgement with an empty `batchId` sets the sender's `lastSentSeq` for that peer to `ackedSeq`, clears its in-flight batches, and resets `pendingBatches` to 0, so that the sender resends from the receiver's applied sequence.

A node whose database is encrypted must send no batch and no snapshot to a peer whose `Hello` reports `encrypted` false, must refuse that peer's sync request with `ENCRYPTION_REQUIRED`, and must end that peer's streams with `ENCRYPTION_REQUIRED` through `refusePeer` where the transport provides it. A node whose database is plaintext may send to an encrypted peer, so that a group can encrypt its replicas, fail over to one of them, and then encrypt the former primary.

---

## First Sync

A replica that joins for the first time copies a full snapshot from its source.

```text
pending -> syncing -> catching-up -> ready
```

### Sync Messages (Normative Wire Format)

```text
SyncRequest { requestId, joinerNodeId, completedTables: List<string>, groupId?, primaryTerm?, supportsStreamVerification?,
              historyTail?: HistoryPoint, commitId?, sequence? }
SyncBatch   { requestId, table, batchIndex, rows: List<Map>, schema?: List<string>, checksum,
              isLastBatchForTable, totalTables?, groupId?, primaryTerm? }
SyncComplete { requestId, snapshotSeq, manifests: List<SyncTableManifest>, groupId?, primaryTerm?,
               historyPoint?: HistoryPoint, resumed?, commitId? }
HistoryPoint { hlc, txId }
SyncTableManifest { table, rowCount, pkHash?, batchDigest? }
SyncAck      { requestId, joinerNodeId, table, batchIndex, success, error?, groupId?, primaryTerm?, partIndex? }
```

### Flow

For page replication, both peers must follow the [snapshot protocol](04-transport.md#page-transfers) in place of the table transfer and manifest checks below.

1. The joiner sends a `SyncRequest`, listing any tables a resumed sync already finished, and always setting `supportsStreamVerification`.
2. The source holds a read snapshot, records `snapshotSeq` as its current sequence, sends the schema as a first batch, which holds the tables in foreign-key order and then the indexes, the views, and the triggers, each kind in the order in which SQLite stores it, then streams each table's rows in `SyncBatch` messages ordered by `batchIndex` from 0. The schema batch carries `totalTables`, the full count the joiner will receive; a source that predates the field omits it and the joiner reports a total of 0. From feature level 4, the source must send a joiner whose live session registers level 4 or higher, and no other joiner, a table `__migrations__` between the schema batch and the first table. The source must read that table from the same snapshot, with the `version`, `name`, and `checksum` of each `_sirannon_migrations` row in ascending `version` order, and send it with a manifest. From feature level 5, the source must send a joiner whose live session registers level 5 or higher, and no other joiner, a table `__expiry_rules__` after `__migrations__`, holding every `_sirannon_expiry_rules` row from the same snapshot, with a manifest. In static mode, the source must send that table between the schema batch and the first table whenever the snapshot holds an `_sirannon_expiry_rules` row.
3. When the schema batch can hold views and triggers, the joiner must first drop every view and trigger that it holds, and must create the triggers only after it verifies every manifest and installs change capture, so that no trigger runs while it loads rows. The joiner acknowledges each batch; an out-of-order `batchIndex` is rejected. On the first batch of a table it clears the target table, then inserts each batch's rows after re-verifying the batch checksum.
4. The source sends `SyncComplete` with a per-table manifest.
5. The joiner verifies each manifest, stores a received `__migrations__` table as its `_sirannon_migrations` rows with its highest `version` in `PRAGMA user_version` in the transaction that completes the copy, transitions to `catching-up`, and applies changes accumulated since `snapshotSeq`. When its lag falls below `maxSyncLagBeforeReady` (or the catch-up deadline passes), it becomes `ready`. The joiner must store a received `__expiry_rules__` table as its `_sirannon_expiry_rules` rows in the transaction that completes the copy. A joiner whose registry has no `rowExpiry` must fail the sync with `ROW_EXPIRY_NOT_LOADED` when that table holds a row.

For a table without a primary key, the source must send each row with the key that [Conflict Resolution](#conflict-resolution) defines, in that key's order. `pkHash` covers those key values.

The source's `maxSyncDurationMs` deadline restarts on every acknowledged batch, so the permitted duration scales with the data; the source aborts when no batch is acknowledged within it. A term change before completion restarts the sync. A `SyncRequest` that carries `historyTail` reconciles a replica's history and receives no copy (see [History Reconciliation](09-failover.md#history-reconciliation)).

### Manifest Verification

With `supportsStreamVerification`, the source sends `batchDigest`: a chained SHA-256 hex digest over the table's batch checksums in order, starting from the empty string, each step hashing the previous digest concatenated with the next batch's `checksum`; an empty table contributes one empty batch. `rowCount` is the total rows streamed. Both sides accumulate these during the stream, so neither re-reads a table. Without the flag, the source sends `pkHash`, the SHA-256 hex digest of all primary key values in primary-key order, which the joiner recomputes by re-reading the table. A manifest is verified by `batchDigest` when present, otherwise by `pkHash`; a manifest with neither fails. Any mismatch wipes the synced tables and restarts the sync.

---

## Replicated Migrations

From feature level 4, a primary must record a migration's schema changes, its row changes, and one `migration` change in the transaction that applies or rolls back the migration (see [02-core.md](02-core.md#replicated-migrations)).

- A `migration` change has `table` `__migration__` and `newData` holding `version`, `name`, `checksum` (16 lowercase hexadecimal digits or null), and `direction` (`up` or `down`).
- A primary that backfills a null checksum must send an `up` change with the stored `name` and no schema or row change.
- A replica must apply an `up` change by inserting an absent version into `_sirannon_migrations`, or by setting the non-null `checksum` on a stored row with the same `name` and a null checksum, and must fail any other `up` change with `BATCH_VALIDATION_ERROR`.
- A replica must apply a `down` change by deleting the version.
- A replica must store its highest applied version in `PRAGMA user_version` in the same transaction, and must run no migration body.

---

## Replicated Expiry Rules

From feature level 5, a primary must record one `expiry` change in the transaction of each migration or rollback step that stores or deletes an expiry rule (see [Row Expiry](02-core.md#row-expiry)).

- An `expiry` change must have `table` `__expiry_rule__` and `newData` holding the rule's `table`, plus its `column` and `unit` when the step stores the rule.
- A replica must store or delete the rule in the transaction that applies the batch.
- A replica whose registry has no `rowExpiry` must refuse with `ROW_EXPIRY_NOT_LOADED` a batch that holds an `expiry` change.
- In coordinator mode, a primary must refuse with `REPLICATION_ERROR` a migration or rollback that holds a Sirannon pragma while the group's feature level is below 5.
- In static mode, an operator must upgrade every replica before the primary (see [DDL Safety](#ddl-safety)).

---

## DDL Safety

A node must validate every schema change that it receives through replication or first sync against an allowlist, which accepts only these statements on the `main` schema: `CREATE TABLE`, `DROP TABLE`, `ALTER TABLE` with `ADD COLUMN`, `RENAME TO`, `RENAME [COLUMN]`, or `DROP [COLUMN]`, `CREATE INDEX`, `CREATE UNIQUE INDEX`, `DROP INDEX`, `CREATE TRIGGER`, `DROP TRIGGER`, `CREATE VIEW` over `SELECT`, `WITH`, or `VALUES`, and `DROP VIEW`. The allowlist rejects a statement that names another schema, that creates a table with `AS SELECT`, or that names `load_extension`, `ATTACH`, `randomblob`, `zeroblob`, `writefile`, `readfile`, or `fts3_tokenizer` outside a string literal. It also rejects a statement that names an object under the reserved `_sirannon` or `sqlite_` prefix as its target, as a rename target, or anywhere in a trigger or view. A `;` must appear only inside a trigger body, between `BEGIN` and the first `END` that closes no `CASE`, and that `END` must be the statement's last token. A trigger body must hold only `INSERT`, `REPLACE`, `UPDATE`, `DELETE`, and `SELECT` statements. A schema change that fails validation fails with `BATCH_VALIDATION_ERROR` in a batch and with `SYNC_ERROR` in a first sync.

The replication engine validates every write that it runs through `execute`, `executeBatch`, `transaction`, or write forwarding against the same allowlist before it runs the write, after the guard of [Reserved Identifiers](02-core.md#reserved-identifiers) has refused temporary objects and reserved names with `FORBIDDEN_SQL`. A statement that begins with `CREATE`, `ALTER`, or `DROP` once its leading whitespace and comments are removed is a schema change; a schema change that fails validation fails with `REPLICATION_ERROR` before SQLite runs it. The engine records an accepted schema change in the change log without its leading whitespace and comments.

In coordinator mode, a primary must refuse `CREATE TRIGGER`, `DROP TRIGGER`, `CREATE VIEW`, `DROP VIEW`, and the `RENAME` and `DROP COLUMN` forms of `ALTER TABLE` with `REPLICATION_ERROR` while the group's feature level is below 3, and must then send no view or trigger in a first sync (see [Recovery and Rolling Upgrades](09-failover.md#recovery-and-rolling-upgrades)). Static mode has no feature level, so an operator must upgrade every replica before the primary; a replica that predates these statements rejects their batch with `BATCH_VALIDATION_ERROR` and applies nothing further from that primary until the operator upgrades it.

### Created Tables

In static mode, and in coordinator mode from feature level 4, a node must watch every table that it creates or that a replicated `CREATE TABLE` creates, in the transaction that creates the table. A table that reuses the name of a dropped watched table is a created table. A node must restore its watched set when that transaction rolls back.

### Renames and Column Drops

A node that runs `ALTER TABLE ... RENAME TO` on a watched table must move the table's change-capture triggers to the new name and rename the table in `_sirannon_version_names` in the same transaction. For `RENAME COLUMN`, a node must rename the column in `_sirannon_version_names`. For `DROP COLUMN`, it must reinstall the table's change-capture triggers without the column and delete the column's entries and its name.

### Triggers During Apply

A trigger is guarded when every table that its body writes to carries Sirannon's change-capture triggers, or when it writes to no table. A node must store a guarded trigger with `NOT EXISTS (SELECT 1 FROM "_sirannon_trigger_silence")` as its `WHEN` condition, written as `WHEN <guard> AND (<condition>)` when the author gave a condition. A trigger whose body writes only to tables without change-capture triggers, virtual tables included, keeps its text and runs on every node. A primary must refuse with `REPLICATION_ERROR` a `CREATE TRIGGER` whose body writes to both kinds of table, or whose body it cannot read.

Only the current primary may set a guard. When a write transaction starts at a `schema_version` that differs from the one at the primary's last committed check, and after each schema change, the primary must bring every guard in line with the watched tables. To change a guard, it recreates every trigger on that table in the order in which SQLite stores them, and it logs each `DROP TRIGGER IF EXISTS` and `CREATE TRIGGER` statement inside the transaction ahead of the transaction's rows. The write transaction fails with `REPLICATION_ERROR` when the primary finds a trigger that writes to both kinds of table or one whose body it cannot read. A replica must store a replicated trigger with the guard exactly as the primary sent it.

A node must insert the row of `_sirannon_trigger_silence` at the start of every transaction in which it applies a replicated batch, a first-sync copy, a device-sync batch, or a history undo, and must delete that row before the transaction commits. The node must also set `PRAGMA defer_foreign_keys = ON` in that transaction. The table holds no row outside such a transaction, so after a failover the new primary runs every trigger for each write that it accepts.
