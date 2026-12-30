# Sirannon domain vocabulary

This file holds the terms this repository uses with a fixed meaning, so a conversation or a document can use them without redefining them. The decision records in `docs/adr/` hold the reasoning behind the designs these terms come from, and `packages/spec/` holds the contract every implementation follows. A term missing here is a term worth adding when it earns a second use.

## Core

- A **driver** adapts one SQLite runtime, such as better-sqlite3 or Node's built-in SQLite, to the contract in `core/driver/types.ts`, and it declares which optional capabilities it provides.
- The **writer lock** serialises every write to one database, and the CDC and sync controllers run their work under the same lock.
- The **change log** is the `_sirannon_changes` table, where triggers record row-level inserts, updates, and deletes for watched tables. It serves subscriptions, replication, and device sync. Sirannon deletes each change after one hour by default, with or without a subscriber, once no subscriber, replica, or device needs it.
- A **compaction** replaces a database file with a copy that leaves out the file's free pages and keeps the rowid of every row, so that replicas, devices, and the change log identify the same rows after it as before it.
- The **write-ahead log**, or WAL, is the file SQLite appends committed changes to before folding them back into the main database file. The fold-back is a **checkpoint**, and a long-lived reader stops checkpoints from making progress.

## Row expiry

- An **expiry rule** is a setting in the database that records which column of a table holds each row's expiry time and which unit that column uses. Every copy of a replication group holds the same expiry rules. Call it an expiry rule, never a TTL index, because Sirannon adds no new kind of index to SQLite.
- A **sweep** is one pass in which the primary deletes the rows whose expiry time has passed.

## Metrics

- **Rows read** is the number of table and index rows that SQLite's cursors move to while SQLite executes a statement, following the rules that Cloudflare D1 publishes, so a scan of 5,000 rows that returns five rows has 5,000 rows read. Sirannon's change-capture triggers add nothing to it.
- **Rows written** is the number of table rows that a statement inserts, updates, or deletes, plus the index entries that it inserts, including the writes of the triggers that the caller defined. Sirannon's change-capture triggers add nothing to it.

## Replication groups

- A **voter** is one of a replication group's voting copies. A group holds at most seven voters, and only a voter can become primary.
- The **in-sync set** holds the voters that have proved they hold every acknowledged write, so only they serve majority reads or become primary. Sirannon acknowledges a `majority` write once every copy in the set holds it, provided that the set holds most of the voters.
- The **durability point** is the position in the primary's change log that a copy must hold before the primary admits it to the in-sync set. From feature level 2, the primary sets it only when its term starts.
- A group's **feature level** records which rules its copies follow. Every copy registers the highest level that it supports, and an operator raises the group's level once every copy supports the new one.
- A copy **drains** when an operator takes it out of service. A draining copy takes no writes and leaves the in-sync set, and a draining primary hands its duty to another copy.
- A **rebuild in place** is a copy that restarts under its existing node ID with an empty or replaced file and copies the whole database from the primary. It rejoins the in-sync set only once it proves that it holds every acknowledged write.

## Clients, devices, and nodes

- A **client** is an application's connection to a Sirannon server over HTTP or WebSocket, through `SirannonClient` for one server or `TopologyAwareClient` for the nodes of a replication group. A client holds no local database.
- A **device** is an end user's app holding a local Sirannon database that it keeps in step with one server database through device sync. A device is not a replication node, so call it a device, never a client or a replica.
- A **replication node** is a Sirannon server in a replication group. Nodes replicate to each other over gRPC, and the node that opens a connection is a client only in the gRPC sense of that connection.

## Backup

- A **backup chain** is one full copy of a database plus an ordered series of change pieces. The newest piece alone restores nothing, and the chain restores everything up to its end.
- A **full copy** is a complete, openable SQLite file produced by the stepped backup interface on the connection that writes, so writes continue in the gaps between its steps.
- A **change piece** captures the write-ahead log frames written since the previous backup, so its size scales with what changed rather than with the size of the database.
- The **chain position** is the always-increasing marker recording where in the database's change sequence a piece starts and ends. Every completion report carries it, and the next change piece starts from it.
- A **destination** is the caller-supplied set of directions Sirannon moves backup bytes through: write a piece, read a piece, and list pieces. Pieces are fixed in size and arrive in any order, because SQLite writes page one last. Sirannon includes no storage client.
- The **checkpoint cycle** is Sirannon capturing the log frames and then folding the log back into the main file, in that order. SQLite's automatic checkpointing is off wherever backups are on, because a checkpoint Sirannon did not choose overwrites frames it has yet to capture.
- The **streaming extension** is the compiled SQLite VFS Sirannon owns, published as one optional npm package per platform, which delivers a full copy to a destination without writing a local file. Where no binary exists for a platform, the **staged fallback** writes a temporary local file first and declares that it did.
- A **capability report** is how a runtime states which backup operations it supports, so a caller learns before running that a browser hands over whole databases only.
- A **restart** is the stepped copy returning to page one because another connection wrote to the source or forced a `RESTART` or `TRUNCATE` checkpoint on it. Sirannon counts restarts and stops with an error after a bound, and it never retries silently.
- A **stall** is the copy moving no pages inside its deadline, which happens when the runtime's event loop never reaches the copy's continuation. Sirannon fails the run rather than waiting.
- The **preferred backup node** is the one node in a replication group whose scheduled backup proceeds, chosen by the coordinator, replica-preferred by default. Chains belong to the node that started them, so a failover starts a fresh chain.
- A **restore** names a moment and produces a database. Sirannon selects the pieces, fetches them through the destination one at a time, and composes the file as they arrive, with a disk floor of the finished database plus one piece plus a capped change log.
- **Safe-to-delete** is the question Sirannon answers from its chain records: which pieces no possible restore still needs.

## Object storage

- A **stored database** is a database whose complete contents are in the store that its `storage` option supplies, while the local disk holds the pages in use and the pending pages.
- A **pending page** is a page whose newest version is only on local disk. Sirannon keeps it there until an upload holds that version.
- An **upload** is the set of pieces that Sirannon writes for one committed state, which hold the pages and index blocks that change together with one root.
- A **root** is the record at the end of an upload that identifies the committed state and points at the index with the location of every page.
- The **disk cache** holds the pages that Sirannon can remove from disk, because a root holds the same version. Call it the disk cache, because SQLite's page cache is in memory.
- **Look-ahead** finds the next pages of an index lookup or a scan so that Sirannon can fetch them in parallel.
- A **hold** keeps the pieces of one root in the store until it ends, so that a developer can copy them to another name or store.
- A **lineage** is the identity of one database file across its roots. A key change and a compaction each write a new file, so each one starts another lineage.
- A **storage group** is a replication group whose members share one stored database.
- The **owner** of a stored database is the process that writes to it, while other processes on the same machine can open it read-only.
