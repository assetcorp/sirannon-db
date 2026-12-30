# Sirannon Coordinator-Backed Failover Specification

This document defines coordinator mode, in which a linearisable cluster coordinator owns primary authority and Sirannon promotes a safe replica when the primary fails. [03-replication.md](03-replication.md) defines the replication engine, the batches, and the first sync that coordinator mode uses.

---

## Cluster Coordinator

Coordinator mode uses a linearisable coordinator to store authority metadata and provide watches. The first production backend is etcd; an in-memory backend is allowed for tests and local development. The coordinator stores only authority metadata (controller lease, node session leases, group configuration, current primary, primary term, in-sync set, and compact progress markers) and never user rows or the replication log.

The coordinator must provide, at least: acquiring and renewing a controller lease; registering, reading, and deregistering node session leases; creating a replication group's state only where the coordinator holds none; reading, writing, and watching replication-group state; comparing and advancing the primary term atomically; adding and removing voters only while the group's voters match those that the caller read; admitting a node to the in-sync set only against a proven durability point; and raising a group's feature level only while every member's live session supports it. A node must create a group only through that create-only operation. A node that creates a group as its primary must record the start of the group's first term in its file before it creates the group's state, and it must remove that record when another node creates the group first. The coordinator must give each group state a version that rises with every write, and a node must ignore a group state whose version is lower than that of the state it holds. The coordinator must also name the store that gave each version, and a node must compare versions only between states from the same store, so that it follows a store built anew or restored from a snapshot from that store's first state.

A coordinator may also provide a watch over the node sessions of a cluster, which calls back with every node holding a live session on each registration and each lapse. A node holding that watch serves reads only from the nodes the watch names (see [05-server.md](05-server.md#get-dbidcluster)), and a node whose coordinator provides no such watch, or that reaches no coordinator, reads from the group's membership alone.

A coordinator may also provide a watch over the controller lease, which calls back with the lease on each change of holder and with none once no node holds it. A standby controller holding that watch bids for the lease only while the watch reports no live holder, while a standby whose coordinator provides no such watch bids once every `tickIntervalMs`.

## Replication Group and Node Identity

A replication group is the set of nodes holding copies of one database and sharing one primary authority; a process may host several groups, with no process-wide global primary. Each data-bearing node has a stable persisted identity, which it keeps when it restarts with an empty or replaced file. Session leases represent a running session and do not replace stable identity. A node that registers a session while an earlier session under its identity is still live replaces the earlier session, as a restarted process does before its previous lease expires. A backup cycle on any node of the group resolves its preferred backup node from the group's membership (see [02-core.md](02-core.md#preferred-backup-node)).

A node that starts while the group names another node primary, or names no primary, must leave the in-sync set in one coordinator write before it registers its session. A node whose file holds no completed sync must also mark itself repairing in that write. A primary must record that its file holds a completed sync when it records the start of its term, because its history is the group's. A node that starts while the group names it primary must accept no write until it keeps primary duty. It must mark itself repairing in one coordinator write when its file lacks the start of the group's current term, or when the highest sequence that it has assigned in its change log is lower than the group's durability point.

From feature level 2, such a node must also prove that it holds every write that it acknowledged, and once it keeps primary duty it must advance the term with itself as primary before it accepts a write. It keeps primary duty at once when the group's record shows that the in-sync set held no majority of the voters during the current term, or when the group has no other voter. While the in-sync set holds another voter, it keeps primary duty once one of those voters reports over its current connection an applied sequence no higher than its highest assigned sequence, and it must mark itself repairing when all of them report a higher sequence or when `coordinator.sessionTtlMs` passes without such a report from the moment that it first finds one of those voters holding a live session. A node whose coordinator provides no watch over node sessions counts that interval from the moment that it starts the proof. While the in-sync set holds no other voter, it keeps primary duty once `n - m + 1` of the other voters that are neither repairing nor faulted report sequences no higher than its highest assigned sequence, where `n` is the number of voters and `m` is a majority of them, or once all of those voters do when fewer remain. It must mark itself repairing when any of those voters reports a higher sequence. Those voters include a voter that has not reconciled its history with the current term (see [History Reconciliation](#history-reconciliation)). A repairing node rebuilds in place through a full copy under its existing identity. A primary must reset a replica's acknowledged sequence whenever that replica opens a new connection.

A group can be left with no in-sync voter and no primary that can serve, as happens when every voter restarts after a promotion whose new primary had not yet recorded the start of its term. While a group names no primary, or names a repairing or faulted one, and its in-sync set holds no voter, a voter that is neither draining, repairing, nor faulted, that holds a live session, and that holds a completed sync can return the group to service. It records in the group's state, under its session lease and the group's current term, the `historyTail` that it would send in a `SyncRequest`, or no transaction when its change log holds none. It asks the coordinator to admit it to the in-sync set once its change log holds the recorded `historyTail` of `n - m + 1` of the other voters that are neither repairing nor faulted, or of all of those voters when fewer remain, and a voter that recorded no transaction counts as held. The coordinator must make that admission only while the group's state is unchanged since the candidate read it, the group still has no in-sync voter and no primary that is neither repairing nor faulted, the candidate holds the session lease that it names and no maintenance record, and each voter that the candidate counts still holds the session lease under which it recorded its tail in the current term. The admission records the candidate's session lease and clears every recorded tail, and the controller then promotes the candidate as it promotes any in-sync voter. A group whose coordinator cannot record tails stays out of service until an operator repairs it.

Each node session includes the node's client address and its replication address. In coordinator mode, a node reaches each member at the replication address in that member's live session, and an implementation must refuse a configured list of peer replication addresses or map of client addresses with `TOPOLOGY_ERROR`.

## Shared Node Sessions

From feature level 4, a process that hosts several groups must register one node session for all of them, and those groups must share that session and one stream to each other node (see [Shared Streams](04-transport.md#shared-streams)).

- When the operator selects no level, a node must create a hosted group at the lowest level that any live shared session in the cluster registers, or at level 5 when that level is lower or when the database has no file on disk.
- When a node creates a group below level 6 without an operator's choice, it must log a warning that contains the ID of each node whose shared session registers a level below 6.
- When the operator selects level 6 or higher, the coordinator must refuse the creation while a live shared session registers a lower level.
- When the operator selects no level, a node must refuse to create a group from a database that holds the page history of a group that the coordinator has no record of.
- When a database holds a first page commit from a creation that the coordinator never recorded, a node must remove that commit before the database starts or joins the same group.
- A hosted node must refuse to start a group below level 4.
- A group must record the session lease under which each in-sync node joined the set, and a recorded node counts towards a majority only while its live session holds that lease.
- A node with a new session must prove its position before the primary admits that session.
- When the ID of the coordinator's store changes, a node must replace its session, and it must hold no primary duty in the new store until it proves its restart under the new session.
- The coordinator must advance the last term in which the in-sync set held a majority only in a write that checks that a majority of the voters hold their recorded leases.
- A node must prove the restart of each hosted group, and recover it, independently of its other groups.
- A node must limit outstanding client writes across its groups to `maxPendingWrites`, a positive integer with a default of 1,024.
- The node must count each transaction once, including forwarded writes and the time it waits for acknowledgement.
- At the limit, the node must reject the next client write with `WRITE_OVERLOADED` before it executes any statement.

A node that pools hosted groups must count groups that it opens or closes towards `maxOpen`.

- When a full pool receives a request for another registered group, it must close the least recently used idle group that it can safely release under a live session lease. If no group qualifies, the pool must reject the request with `WRITE_OVERLOADED` before it opens the file.
- The pool must keep a group open until its last caller returns. It must then wait `idleTimeoutMs` before it closes the group unless it needs to make room at capacity.
- Before it releases an idle group, the primary must receive each other member's acknowledgement of its latest write on the current connection.
- A replica must keep the group open while it has a connection to the primary for that group.
- Each member must finish any pending backup capture before it releases the group.
- When the application closes the database of a pooled group, the pool must release its place and may reopen the group for a later request.
- A node must reopen only registered groups.
- A node must apply the restart rules unless it can prove that its complete copy has stayed unchanged since it closed the group under the same live in-sync lease.
- A node that resumes the same primary term must preserve its acknowledgement position and the proof that it requires for each full copy.
- A node that became primary while the group was closed must record the start of its term before it accepts a write.

An operator moves a group into a cluster of shared node sessions with one coordinator write.

- The coordinator must refuse the move unless the source state is unchanged since the operator read it and is not retired, the destination holds no state for the group, and every member holds a live destination session at level 4 or higher and no source session.
- The move must copy the group's primary, term, durability point, members, in-sync set, recorded leases, and maintenance records to the destination at level 4.
- The move must replace the source state with a retired state at level 4 that records the destination, no primary, and an empty in-sync set.
- The destination primary must prove its restart before it accepts a write.

Each node that hosts groups follows these rules for every group.

- A node must read its primary authority, with the node sessions and maintenance records that the check needs, in one linearisable coordinator read.
- A node must accept a group's batches and first-sync data only from the group's current primary, and the primary must accept acknowledgements, forwarded writes, and sync requests only from a member.
- A node must refresh a group's state before it checks a message that carries a higher term for that group.
- A node must refuse a message for another group, from an earlier term, or from a node other than the current primary with `STALE_PRIMARY`, and the primary must refuse a non-member with `TOPOLOGY_ERROR`.
- A node must fail a write with `COORDINATOR_UNAVAILABLE` when it can read no group state, with `AUTHORITY_LOST` when its session lease is unproven or replaced, and with `NODE_DRAINING` while its machine drains.
- A node that loses the term or its lease during a `transaction` callback must roll that transaction back.

## Term Fencing

Each group has a monotonically increasing `primaryTerm`. Every coordinator-mode write path and replication message carries the current term; promotion atomically increments the term, records the new primary, and removes the former primary from the in-sync set. A primary may accept writes only while it proves current authority, and must fail closed for new writes and for in-flight writes that cannot prove it when renewal fails. The coordinator must apply a primary's change to the in-sync set, the durability point, or the set's admissions only while the group names that node as primary in the term that the change carries. A primary whose change the coordinator refuses this way must fail the write that waits on the change with `STALE_PRIMARY`. Replicas reject batches, sync messages, and forwarded writes from a stale term or a non-current primary. A former primary that observes a newer term demotes, leaves the in-sync set, and reconciles its history with the new primary's as any replica does (see [History Reconciliation](#history-reconciliation)). The former primary must undo each write that only it held and keep a copy in `_sirannon_rolled_back_changes`. An operator can still mark a node faulted, which keeps it out of the read, write, and promotion paths until the operator remediates it. A node must record that it holds quarantined writes whenever it finds itself in the faulted set, and that includes the first group state that it reads after a restart. Once an operator clears its fault and marks it repairing, the node must rebuild through a full copy, and the copy deletes that record.

## In-Sync Set and Promotion

The in-sync set holds the primary and the voters that hold every write that the primary acknowledges, and only a node in the set serves `majority` reads or qualifies for promotion. On promotion, the coordinator must reset the durability point to 0 below level 6. From level 6, it must retain the commit ID and sequence until the new primary records the start of its term. Before a new primary sends a batch, answers a sync request, admits a node, or acknowledges a write, it records the start of its term: it resets every replica's acknowledged sequence and raises the durability point to the newest history sequence in its change log. From feature level 2, the primary must change the durability point only when it records the start of its term, and only the current primary admits a node to the set (see [Recovery and Rolling Upgrades](#recovery-and-rolling-upgrades) for level 1). The primary admits a node only once the node's applied sequence in that primary's log reaches both the group's recorded durability point and the highest sequence that the primary has acknowledged, and the node has reconciled its history with that primary's. From the moment that the primary requests an admission, it must wait for the node to hold every write that it acknowledges, although only the voters that the coordinator records in the set count towards the majority. The primary must also keep counting a node whose removal it requests until the coordinator records the removal. The primary must never admit a repairing or faulted node. A repairing node that finishes the sync that rejoins it must clear its repairing flag in one coordinator write that states that it finished that sync in the current term, and the coordinator must refuse to clear the flag on a request from that node that lacks that statement. A node that an operator marks repairing must rebuild through a full copy, whether it is starting or already serves its data, once it has kept the changes that the primary can lack (see [History Reconciliation](#history-reconciliation)). A node that serves its data when an operator marks it repairing must make no coordinator write that marks it repairing during that rebuild, and it must read the group's state again before it starts the full copy. When that state shows that an operator has cleared the flag, the node must cancel the rebuild and keep its rows. The primary must remove from the set a replica that reports a storage or sync error, or that has not acknowledged over its current connection a change whose sequence the primary assigned more than `coordinator.maxReplicaLagMs` earlier. The coordinator must refuse a removal that the primary requests when the in-sync voters that remain are fewer than a majority of the voters.

The group records the last term in which the in-sync set held a majority of the voters. The coordinator must set that record to the current term on every write that leaves the set with that majority, and also when it raises the feature level. An operator's write of the group's state that states no such term must set it to the term that the write records.

Automatic promotion may choose only a replica whose session lease is alive, that is in the in-sync set, that has no storage, checksum, sync, or repair error, and whose promotion the controller can record while atomically advancing the term. A promotion proceeds only while the group has no primary or its primary is the node that the controller found unfit, so that two promotion attempts that saw the same failure advance the term once. When no replica qualifies, Sirannon fails closed with `NO_SAFE_PRIMARY` and does not promote an arbitrary node. Production-safe automatic write failover requires at least three voting data-bearing nodes in a group.

## Voter Changes

The members of a group are its voters and its pending voters. When an operator adds a voter, the coordinator records the node as a pending voter and marks it repairing. A pending voter counts towards no majority, and the controller never promotes it. The coordinator moves a pending voter into the voters and the in-sync set in one write, on the request that admits it once it finishes a full copy in the current term. When an operator removes a voter or a pending voter, the coordinator removes the node from the voters and from every set that the group records for it. A group state written without a list of pending voters has no pending voters. The coordinator must refuse to create a group, or to add a voter, when the voters and the pending voters would number more than seven.

While the group has a pending voter, the coordinator must refuse every voter change except the removal of that pending voter. The coordinator must also refuse to remove the current primary, and it must refuse to remove a voter when the in-sync voters that remain are fewer than a majority of the voters that remain. Removing a pending voter changes neither count, so the coordinator never refuses it for that reason.

The primary must refuse acknowledgements, forwarded writes, and sync requests from a node outside the group's members. A node outside its group's members must refuse reads and writes with `TOPOLOGY_ERROR`. The primary must count a write against the voters in the newest group state that it holds when it acknowledges the write.

## History Reconciliation

Groups below level 6 must follow this section. From level 6, groups must follow [Page Replication](#page-replication). Each node in coordinator mode records the primary term whose history it holds, whatever its `initialSync` setting, and a node that starts with `initialSync` false and no recorded term must record the current term. A primary records the term that it leads once it has recorded the start of that term, and a replica records a term once it has reconciled its history with that term's primary, through a resumed answer or a full copy. The `txId` of a transaction identifies it in the history, and the highest HLC among its changes gives its position there.

With `asNewDatabase`, `restoreBackup` must leave no recorded term in the file that it rebuilds (see [Restore as a new database](02-core.md#restore-as-a-new-database)).

A node must record the newest history transaction that it holds without a change-log entry as its history base, in `_sirannon_meta` under `replication_history_base`, as the JSON object `{ hlc, txId }`. A full copy sets the base to the transaction that the copy ended with, and [Change-Log Retention](02-core.md#change-log-retention) raises it to the last transaction that it deletes.

When the group's term differs from the term that a replica records, the replica sends the current primary a `SyncRequest` whose `historyTail` names the newest history transaction in its change log, or its history base when that one is newer, and the replica keeps serving its data until the answer arrives. The replica sends the request again when no answer arrives within `syncAckTimeoutMs`, when the primary refuses it, or when the term changes. A node that held primary authority in the term that it records sends the request too, once the group moves to a later term. A repairing or faulted node and a node that is copying send no such request, because the repair and copy paths rejoin them, and a replica that holds neither a history transaction in its change log nor a history base asks for a full copy.

**Position before reconciliation.** A replica that has not reconciled its history with the current term must send the primary a position report whenever the primary's `Hello` or `GroupOpen` for the group sets `history_term_reports`.

- A node that applies these rules must set `history_term_reports` in every `GroupOpen` and in every `Hello` that carries its `role`.
- The replica must send the report only while it serves its data, is outside the in-sync set, and is neither repairing nor faulted.
- The report must be a `ReplicationAck` with an empty `batchId`, the highest applied sequence of the primary's change log in `ackedSeq`, and the term that the replica records in `historyTerm`.
- A primary must count a report that carries `historyTerm` only towards its restart proof.

A node that holds a completed sync must keep its rows until it has kept every history change that the primary can lack, and only then start a full copy. A repairing node therefore starts with its rows in place, and before it rebuilds it sends the same request, which the primary answers as below. On a resumed answer whose shared transaction the node holds a record of, the node copies into `_sirannon_rolled_back_changes` every history change with an HLC higher than the shared point's, and marks each one as compared with the primary. On any other answer, because the primary no longer keeps the history to compare against, the node copies every history change that the current primary did not write, and marks each one as not compared. A replica that refuses a resumed answer keeps its changes the same way before it asks for a full copy. A faulted node, and a repairing node that has not finished the full copy for the current term, process no batch while they serve their data, so that no change from the primary joins the history that they keep.

The primary answers a request that carries `historyTail` only once it has recorded the start of its term. When the primary's change log holds the tail's `txId`, or the tail is the primary's history base, the shared point is that transaction; otherwise the shared point is the newest history transaction, in the change log or as the history base, that the primary held when its term began and whose HLC is lower than the tail's. With a shared point, the primary answers with a `SyncComplete` that sets `resumed`, names the shared point in `historyPoint`, sets `snapshotSeq` to the shared transaction's highest sequence in the primary's change log, or to the sequence before the oldest change in that log when the shared point is the history base, and carries no manifests, and the primary keeps its change log after that sequence from pruning until the replica reports its position or `maxSyncDurationMs` passes. Without a shared point, the primary removes the replica from the in-sync set, resets the replica's acknowledged sequence, and answers with a `SyncComplete` that leaves `resumed` false. On that answer the replica asks for a full copy, unless it cancels its rebuild as [In-Sync Set and Promotion](#in-sync-set-and-promotion) requires.

On a resumed answer the replica runs one transaction that copies into `_sirannon_rolled_back_changes` every history change with an HLC higher than the shared point's; undoes those changes, newest first and from the row images in its change log; deletes them and the column versions stamped after the shared point; keeps the change-log entries that the undo writes without a node ID or HLC, so that local subscribers and live queries receive the reverse changes while the undo replicates to no peer and joins no history; records that it has applied the primary's change log up to `snapshotSeq`; and records the answer's term. A reader sees the replica's data from before that transaction or from after it. The replica then sends `snapshotSeq` to the primary as a `ReplicationAck` with an empty `batchId`, so that the primary resends its history after that sequence. The replica refuses a resumed answer and asks for a full copy when a change to undo is a schema change or lacks the row image that the undo needs, when it holds no record of the shared transaction, or when its history base is a later transaction than the shared one.

Before the primary streams a full copy for a request that carries no `historyTail`, it removes the joiner from the in-sync set and resets the joiner's acknowledged sequence, because the copy replaces the joiner's rows. From then until it streams that joiner another full copy or loses primary authority, the primary admits the joiner to the in-sync set, and counts it toward a write concern, only on an acknowledgement whose `copyRequestId` equals that request's `requestId`. The joiner sends its acknowledgements on its `Replicate` stream and its request on its `Sync` stream, and gRPC keeps messages in order only within one stream, so an acknowledgement that the joiner sent before the copy can reach the primary after the reset. The primary may still use any acknowledgement from the joiner to choose the next batch that it sends. The joiner must also remove itself from the in-sync set before it sends a request for a full copy. Until the primary removes the joiner before it streams the copy, an acknowledgement that the joiner sent while it served its data can readmit it. Such an admission loses no write, because the primary admits a node only once it holds every write that the primary has acknowledged, and the joiner keeps its rows until the primary streams the copy. The primary then waits for the joiner on every later write until it removes the joiner, before it streams the copy or under the `coordinator.maxReplicaLagMs` rule. From that removal until the copy completes, the `copyRequestId` rule keeps the joiner out of the set whatever release the primary runs. In coordinator mode the copy's `SyncComplete` names in `historyPoint` the newest history transaction that the copy holds. Once the copy is verified, the joiner copies into `_sirannon_rolled_back_changes` every history change with an HLC higher than that transaction's, marked as compared with the primary, because the copy replaced the rows that those changes wrote. In the same transaction it deletes every stamped change and every column version that predates the copy, records that transaction as the point at which its history begins, records the copy's term, and records the copy's `requestId`. Every `ReplicationAck` that the joiner sends after that transaction carries the recorded `requestId` as `copyRequestId`. A joiner that predates the field sends no `copyRequestId`. After a full copy from a primary that applies this rule, such a joiner therefore stays out of the in-sync set and counts toward no write concern until it is upgraded and completes another full copy from that primary, or until the group moves to a later term. An operator can start that copy by marking the node repairing.

A replica that gains primary authority while it reconciles stops reconciling and keeps its data, because its history then becomes the group's, unless a full copy has already replaced the rows of one of its tables.

Only a request that reconciles a replica's history carries `historyTail`. A primary that predates these fields ignores `historyTail` and streams a copy, and a replica that receives a copy batch answering its reconciling request asks for a full copy. A replica that predates these fields never sends `historyTail`, so it reconciles no history, and every sync that it requests is a full copy.

## Controller, Liveness, and Maintenance

One active controller per cluster holds the controller lease and makes failover decisions; standby controllers watch the lease and take over on loss. A controller that takes the lease must not promote a replica over a primary whose live session it has not read since taking the lease until one full session lease length, as configured on the node that hosts the controller, has passed since it took the lease. That wait gives every node time to register its session again with a coordinator that lost the sessions, such as one restored from a backup or built anew. Once the controller has read the primary's live session, the wait no longer applies to that primary, and the controller can promote a replica on its first check after that session lapses. Every node in a cluster must use the same session lease length. Coordinator lease expiry or explicit deregistration is the authoritative node-death signal; a transport disconnect is connection state that may drop a replica from the in-sync set but must not by itself trigger promotion. Coordinator mode provides maintenance primitives to drain a node, move primary duty before planned work, remove replicas from safe sets, wait for in-flight work, deregister a session, and rejoin after restart. Sirannon does not provision infrastructure; it detects registration through the coordinator, assigns work, validates catch-up, and marks a node safe only once it is current.

The controller follows these rules for hosted groups.

- The controller must examine every group on each change that its cluster watch reports, when it takes the lease, when the watch starts or restarts, and at least every 60,000 ms.
- The coordinator write that records a promotion must check the controller lease, the group's version, the target's live session, the former primary's session or its absence, both nodes' maintenance records, and the absence of a stopping record for the target, must increment `primaryTerm`, and must reset the durability point to 0 below level 6.
- The preferred voter of a group is the voter that a stable hash of the group ID selects.
- When the primary is absent or unfit, the controller must promote the preferred voter if it is eligible, and otherwise the first eligible voter.
- While the primary is fit and every voter is eligible, the controller must move primary duty to the preferred voter.
- The controller must promote no voter in a group with fewer than three voters.
- An operator drains a machine with a maintenance record that lasts until the operator removes it, and the controller must move primary duty off a draining machine and promote no voter on it.
- A node that stops on request, or that closes its last group and stops recording promotions for its closed groups, must first record, under its session lease, that it is stopping, and must keep recording the start of every term in which a promotion that committed before that record names it primary, until its view of the cluster includes the record. The controller must move primary duty off a stopping node and promote no voter on it. A node that serves a group again removes its stopping record.

## Recovery and Rolling Upgrades

When Sirannon cannot prove a safe primary, it fails closed; there is no force-promotion or unsafe-recovery API. An operator restores a backup, rebuilds a node, or repairs the deployment, then rejoins through the normal sync path. Nodes register package, spec, and protocol compatibility metadata; the controller rejects an incompatible major protocol change and allows mixed minor or patch levels only while metadata formats, wire formats, and safety semantics stay compatible. New durable metadata or new safety semantics require an explicit cluster compatibility gate before activation, unless a node that predates them only loses admission to the in-sync set and credit toward write concerns, as with `copyRequestId` (see [History Reconciliation](#history-reconciliation)).

Each group records a `featureLevel`, which is 1 in a group state written without one. A node must register in its session the highest feature level that it supports, and must refuse to start when the group's level is higher. The coordinator must raise the level only on an operator's request, only while every member holds a live session that registers that level or a higher one, and must refuse to lower it. At level 1, a primary must also raise the durability point to the sequence of each `majority` write before it acknowledges the write, and a replica may ask the coordinator to admit it once its applied sequence reaches the durability point, in the same write that clears its repairing flag. From level 2, the primary changes the durability point only when it records the start of its term, and only the primary requests admissions. From level 3, a primary replicates triggers, views, renames, and column drops and guards each trigger (see [Triggers During Apply](03-replication.md#triggers-during-apply)), and a node must create a new group with a private session at level 3. From level 4, groups share node sessions and streams (see [Shared Node Sessions](#shared-node-sessions)), a batch may continue a transaction (see [Transactions Across Batches](03-replication.md#transactions-across-batches)), and migrations and their history replicate (see [Replicated Migrations](03-replication.md#replicated-migrations)). From level 5, a primary replicates expiry rules (see [Replicated Expiry Rules](03-replication.md#replicated-expiry-rules)). From level 7, a group with page replication keeps its [column versions](03-replication.md#column-versions) in the compact layout. A node whose file records the start of a primary term but no sync at all held primary duty under a release that recorded no completed sync for a primary, so on start it must record that its file holds a completed sync and keep its rows.

### Page Replication

- The coordinator must restrict [page replication](03-replication.md#page-replication) to hosted groups at level 6 or higher.
- Before creating a group at level 6 or higher, the primary must durably record the first snapshot's commit ID and highest assigned change-log sequence in the database.
- The coordinator must check the level of every live shared session in the transaction that creates the group and records the snapshot as its durability point.
- The coordinator must admit only the first primary to the in-sync set at creation.
- An existing group must follow the [upgrade rules](#recovery-and-rolling-upgrades) to reach level 6.
- The coordinator must raise a group to level 6 before it raises the group to level 7.
- The coordinator must raise a group to level 7 only while every shared node with a live session in the cluster registers level 7 or higher, and it must check those sessions in the transaction that stores the level.
- The primary must keep accepting writes while the group rises from level 6 to level 7.

**Upgrade to level 6**

- The primary must pause new writes and finish outstanding writes before it takes the upgrade snapshot.
- The coordinator must accept a pending snapshot ID only while the primary holds authority and the in-sync set holds a majority.
- Each in-sync replica must request the [upgrade snapshot](04-transport.md#page-transfers) with the pending ID as its `requestId`.
- Both peers must keep the replica in the in-sync set during this transfer.
- Each in-sync member must verify and durably save the snapshot alongside its current database before it confirms that ID to the coordinator.
- The coordinator must wait for every in-sync member to confirm the pending ID under its recorded live lease in the current term.
- The coordinator must set level 6 and record the snapshot's ID and sequence as the durability point in one write.
- The coordinator must abort the pending upgrade if an in-sync member fails to save the snapshot or any group member loses its lease.
- The coordinator must also abort if the primary, term, membership, or in-sync set changes.
- Each member must keep writes paused until it verifies the coordinator's decision, including after a restart.
- Each member must keep the original database on abort and serve only the recorded snapshot or its successors on success.
- At the switch, each member must discard outstanding row batches and acknowledgements from the previous level.

**Recovery and promotion**

- Each node must recover the last complete commit ID and sequence together.
- Each voter must include both values in [restart and takeover reports](#replication-group-and-node-identity), even for an empty change log.
- A restarted primary, and below level 7 a takeover candidate, must hold the group's durability commit before it counts a report.
- It must count a report as no higher than its history when that history includes the reported commit at the reported sequence, or when the reported sequence is lower than the group's durability point.
- It must treat every other report as higher.
- A voter that lacks the durability commit must record its takeover report, and below level 7 it must not ask the coordinator to admit it.
- From level 7, a primary must record in the database the version of the group's state that it holds and the ID of the coordinator's store, in its first commit of each term and in its first commit after a raise to level 7.
- The primary must make its first commit of a term before it confirms a write in that term.
- The first primary of a group that starts at level 7 must make that commit as soon as the coordinator records the group.
- Before a node creates a group, it must remove a version that the database records for another group.
- The write that raises a group to level 7 must record `commitVersionFloor`, which is the newest version in the coordinator's store when the coordinator reads the replaced state.
- The write that creates a group at level 7 must record a `commitVersionFloor` of 0, and every later write of the group's state must keep the recorded value.
- When the record of a group at level 7 holds no `commitVersionFloor`, the write that records the start of a term must record the newest version in the coordinator's store as `commitVersionFloor`.
- A primary that restores `commitVersionFloor` must make its first commit of the term before it waits for a client's write.
- The write that raises a group's feature level must clear every recorded takeover report.
- Each voter whose database records a version must send that version and its store ID as `commitVersion` and `commitStoreId` in its restart and takeover reports at every level, and the coordinator must record them from level 7.
- A recorded version ranks only when it comes from the group's current store and is higher than `commitVersionFloor`.
- When both versions rank, a lower version is a lower report, and a higher version is a higher report.
- When both versions rank and are equal, a report is no higher only when the node's history includes the reported commit.
- When one version ranks, the other copy is lower when it records no version, or when its version comes from the group's current store and is at or below `commitVersionFloor`.
- When neither copy records a version, the node must follow the rules for level 6.
- In every other case, a report is no higher only when the node's history includes the reported commit.
- From level 7, a restarted primary or a takeover candidate whose database records no version from the coordinator's current store must count `n - m + 1` reports from the other voters that are not faulted, or a report from each of them when fewer remain.
- That count must include the repairing voters, and neither the record of an in-sync majority nor a report from one in-sync voter can replace it.
- A higher report from a repairing voter must not count, and it must not make the restarted primary mark itself repairing.
- From level 7, a repairing voter must also send restart and takeover reports, and a voter whose file holds no completed copy must report that it holds no position, which is a lower report.
- The coordinator must refuse to admit a takeover candidate that counts fewer reports than these rules require.
- From level 7, a takeover candidate that lacks the durability commit must also count the reports of at least `n - m` other voters, and the coordinator must refuse to admit it with fewer.
- A promoted voter that holds its recorded in-sync lease must start its term even when it lacks the durability commit, and it must record its latest commit as the new durability point.
- The coordinator must accept a durability point with a lower sequence only in the write that records the start of a term.
- Before it confirms a write, a primary that lowered the durability point must raise its highest assigned change-log sequence to at least that of the previous durability point.
- Below level 7, when every voter that is neither repairing nor faulted holds a live session and a takeover report, and none of them can count enough reports, each of those voters must report `NO_SAFE_PRIMARY` as a replication error once for each version of the group's state.
- From level 7, when every voter that is not faulted holds a live session and has a report under it, and no voter can count enough reports, the restarted primary and each takeover candidate must report `NO_SAFE_PRIMARY` as a replication error once for each version of the group's state.
- The primary must record the commit ID with the durability point at the start of each term.
- The primary must count only acknowledgements from the current group opening that prove the required commit or a verified successor.
- For admission, the primary must verify both the durability point and the latest commit that it confirmed.
- The controller must refuse promotion with `NO_SAFE_PRIMARY` when it cannot prove that an eligible voter holds every write confirmed at `majority` or `all`.
- When a level 6 group's record lacks its page snapshot ID, the primary must restore that ID from its file in the write that records the start of its term, and only while it holds the session lease that the record binds to it in the in-sync set.
- The coordinator must accept a page snapshot ID only while the group's record lacks one.

**Rejoining a group**

- For [history reconciliation](#history-reconciliation), both peers must use page positions in place of row history to resume replication.
- A replica with a valid page position must request a [resume](04-transport.md#page-transfers) from that position.
- The primary must accept a resume only if it verifies the requested position and can resend every later commit.
- On refusal or without a valid page position, the replica must request a full copy and, before installation, keep a copy of each write that only it held with its [rolled-back changes](03-replication.md#replication-tables).
- The replica must retain the snapshot's change log and column versions and record the request ID as `copyRequestId` at installation.
- The replica must include that ID in each acknowledgement until it installs another snapshot.
- Until the next full copy or term, the primary must count only acknowledgements from that replica that match the request ID.
- After a file replacement, the node must start a fresh [backup chain](02-core.md#preferred-backup-node).
- A node must invalidate its page position after compaction, restore, or a key change.
- A primary that proves its authority after a file replacement must assign a new commit ID to the replacement snapshot.

### Live Compaction

- At feature level 6 or higher, the primary must keep accepting writes under the same durability rule while the replicas copy the compacted file.
- Each participating replica must serve reads and acknowledge writes from its current file until it installs the replacement.
- A private copy must never count towards promotion or write durability.
- Before replacing its file, the primary must include every intervening commit and prove its authority in the same term.
- The replacement must follow the last live commit in replication order under a new commit ID at the same sequence.
- A replica must install the replacement atomically before acknowledging it or applying later commits.
- Both peers must retain the last full copy's `copyRequestId` for acknowledgements across the switch.
- The primary must refuse a resume from the old layout.
- The primary must release the writer after the switch and wait for each participating replica to acknowledge the replacement before returning success.
- If the primary switches files, a replica that misses the replacement must request a full copy before resuming page replication.

## Node Health

```text
NodeHealth {
  state:    'healthy' | 'degraded' | 'failing_over' | 'repairing' | 'syncing' | 'unavailable'
  reason:   'in-sync' | 'lagging' | 'coordinator-unreachable' | 'draining' | 'repairing' | 'faulted' | 'not-member' | 'sync-pending' | 'no-group-state'
  canRead:  boolean
  canWrite: boolean
}
```

`canRead` is true when the sync phase is `ready`, the group's members include the node, and the group's draining, repairing, and faulted sets exclude the node; `canWrite` also requires current primary authority.

The first matching condition sets `state` and `reason`: a `syncing` or `catching-up` sync phase, `syncing`; no group state, `unavailable`/`no-group-state`; the group's members excluding the node, `unavailable`/`not-member`; the repairing set holding the node, `repairing`; current primary authority without `canWrite`, or a hosted primary that has not yet proved its new session lease, `failing_over`; `canRead` false, `unavailable`; a last successful coordinator call older than the node's session lease, `degraded`/`coordinator-unreachable`; the in-sync set excluding the node, `degraded`/`lagging`; no match, `healthy`/`in-sync`. `NodeHealth` covers only the reporting node, so the state of another node in the group never changes it. A `syncing`, `failing_over`, or `unavailable` reason names the excluding condition: `sync-pending`, `draining`, `faulted`, or `not-member`.

Outside coordinator mode the state is `syncing` during a `syncing` or `catching-up` sync phase, `unavailable`/`sync-pending` during a `pending` one, and `healthy`/`in-sync` during a `ready` one; `canRead` is true when the sync phase is `ready`, and `canWrite` also requires the primary role.

## Conformance Invariants

Coordinator mode conforms only when its test suite proves, with a real coordinator and real multi-node groups: at most one writable primary per group and term; no loss of a `majority`-acknowledged write when only the failed primary is lost; stale primaries reject writes, batches, forwarded transactions, and sync messages; minority partitions fail closed for writes; only in-sync replicas are promoted; clients reroute writes to the new primary or receive a clear error; a returning former primary rejoins through sync without an operator, undoes every write that only it held, and keeps a copy of each of those writes in `_sirannon_rolled_back_changes`; a node restarted while its previous session is still live rejoins under its identity; a replica that holds history which the new primary lacks discards that history and resumes from the new primary's; a replica is readmitted to the in-sync set only once it holds every write in the new primary's history up to the durability point; a copy that restarts under its identity with an empty or replaced file is never promoted and rejoins the in-sync set only after a full copy; a restarted primary keeps its duty, in a new term, only when it holds every `majority`-acknowledged write; a primary that returns first after every voter of its group stops keeps its duty once the other voters return, when it holds every `majority`-acknowledged write, even when one of those voters has not reconciled its history with the current term; a group whose new primary stops before it records the start of its term, while every other voter restarts, returns to service under a voter that holds every `majority`-acknowledged write; a node that stops on request receives no promotion while it closes its groups, and every group accepts writes after every node stops and restarts; under concurrent write load with every voter live and current, every `majority` write succeeds; the primary removes a stalled in-sync replica within `coordinator.maxReplicaLagMs` and one coordinator write; a group never holds more than seven voters; the coordinator refuses to raise the feature level while a member's session registers a lower one; removing a voter never removes the current primary or leaves fewer in-sync voters than a majority; an operator can always remove a pending voter; a primary that stops between creating its group and serving its first write keeps primary duty when it restarts; moving each copy of a group in turn under write load, the primary included, loses no `majority`-acknowledged write; of two nodes that create the same group together, only one creates its record; and health state reports write availability, read availability, coordinator status, current primary, primary term, and repair state accurately.
