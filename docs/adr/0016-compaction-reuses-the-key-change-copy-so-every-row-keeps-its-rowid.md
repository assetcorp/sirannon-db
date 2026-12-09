# Compaction reuses the key-change copy, so every row keeps its rowid

Sirannon identifies a row of a table without a primary key by its SQLite rowid, in the change log, in replication batches, and in device sync. SQLite's `VACUUM` can give those rows new rowids: with SQLite 3.53.4, `VACUUM` gave new rowids to 3,332 of the 3,334 rows left in a table of 5,000 rows after a third of them were deleted. After a `VACUUM` on a database without replication, Sirannon logged an edit to one row against rowid 20, which every device that synced before the `VACUUM` holds as a different row. Sirannon therefore refuses a plain `VACUUM` while the change log records the rows of a watched table under the SQLite rowid, and it offers `compact`, which rewrites the file through the key-change copy that keeps every rowid. `packages/spec/02-core.md` carries the rules under Reserved Identifiers and Compaction.

## Why this over the alternatives

- **Identifying a keyless row by its whole content**, as PostgreSQL's `REPLICA IDENTITY FULL` does. That choice would change the identity that every change-log entry, full copy, device snapshot, and column version carries, and two identical rows would share one identity when device sync resolves a conflict.
- **Requiring a primary key on every replicated table**, as MySQL Group Replication does. Sirannon would then refuse schemas that it accepts today on every database that replicates or syncs devices.
- **Replaying `VACUUM` on every node.** Devices would never receive the `VACUUM`, and since SQLite documents no rule for which rowids a `VACUUM` assigns, no node can know that another node assigned the same ones.
- **`VACUUM INTO` followed by a check of the rowids.** In the same test, `VACUUM INTO` kept every rowid, but SQLite documents no such guarantee, and SQLite refuses to execute `VACUUM INTO` inside the read transaction that pins the copy to the moment when Sirannon starts to record later writes.

## Decision

- A keyless table's rowid stays the identity of its rows. Full copies and device snapshots read each row with its rowid, and a key change keeps every rowid, as ADR 0013 records.
- The query API refuses a `VACUUM` without `INTO` with `FORBIDDEN_SQL` while the change log records the rows of a watched table under the SQLite rowid, whether the database or a replication engine executes the statement. Because the engine opens a transaction around each write, SQLite fails every `VACUUM` that a replication engine executes, and on that path the refusal replaces SQLite's error with one that points the caller to `compact`.
- `compact` follows every rule of the key change, with the database's current key as the target key, or with no key for a plaintext database. It copies a snapshot, applies the writes made during the copy in rounds, holds writes only for the last round, replaces the file under the marker that survives a crash, and starts a new backup chain with a full copy. pg_repack rebuilds a PostgreSQL table in the same way, since it copies the table, replays the writes that its triggers recorded during the copy, and then switches the table to the new file.
- A compaction leaves out the key change's status, so `encryptionStatus` reports no compaction and `changedAt` keeps the time of the last key change.
- On a driver that has neither Sirannon's `sirannon_export` function nor SQLCipher's `sqlcipher_export`, the copy writes the schema and every row with its rowid through SQL, inside the read transaction that holds the snapshot.
- A replication group compacts one copy at a time, as MongoDB documents for `compact`. When the node is the primary, an operator first moves primary duty to another copy. The operator then stops the database's replication engine on that node, compacts the database, and starts the engine again, and the copy rejoins the in-sync set only once it proves that it holds every acknowledged write, as ADR 0012 sets out.

## Cost

- A compaction needs free disk for a second copy of the database's live pages while it runs.
- A copy whose engine is stopped for a compaction leaves the in-sync set, so a group of three voters keeps accepting `majority` writes only while both of the other voters stay in sync.
- Every compaction starts a new backup chain, so the next backup turn writes a full copy.
- The SQL copy is a second copy path that Sirannon has to keep correct beside `sirannon_export`.

## References

- SQLite rowid tables: <https://www.sqlite.org/rowidtable.html>
- SQLite session extension, rowid tracking for tables without a primary key: <https://www.sqlite.org/session/c_session_objconfig_rowid.html>
- PostgreSQL publication and replica identity: <https://www.postgresql.org/docs/19/logical-replication-publication.html>
- MySQL generated invisible primary keys: <https://dev.mysql.com/doc/refman/8.4/en/create-table-gipks.html>
- MongoDB `compact`: <https://www.mongodb.com/docs/manual/reference/command/compact/>
- pg_repack: <https://www.pgxn.org/dist/pg_repack/doc/pg_repack.html>
