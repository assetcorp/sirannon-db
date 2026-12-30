# Sirannon Object Storage Specification

This document defines object storage mode, in which a caller-supplied store holds a whole database and the local disk holds the pages in use and the pages that the store lacks. [02-core.md](02-core.md) defines the database, and [09-failover.md](09-failover.md) defines the groups that [Storage Groups](#storage-groups) extends.

---

## Options

```text
StorageOptions {
  store:               PageStore
  name?:               string             (default: the database's id)
  confirmWrites?:      'disk' | 'store'   (default: 'disk')
  cacheBytes?:         number             (default: 256 MiB, recommended)
  maxPendingBytes?:    number             (default: 1 GiB, recommended)
  uploadPendingBytes?: number             (default: half of maxPendingBytes, recommended)
  uploadIntervalMs?:   number             (default: 10_000, recommended)
  uploadOnClose?:      boolean            (default: true)
  requestTimeoutMs?:   number             (default: 30_000, recommended)
}

StorageLimits {
  cacheBytes?:         number             (default: 10 GiB, recommended)
  maxPendingBytes?:    number             (default: 10 GiB, recommended)
  parallelRequests?:   number             (default: 256, recommended)
  readThreads?:        number             (default: 16, recommended)
}

PageStore extends BackupDestination {
  writePieceIfAbsent(name: string, index: number, bytes: Bytes): async -> boolean
  readPieceRange(name: string, index: number, offset: number, length: number): async -> Bytes
  deletePiece(name: string, index: number): async -> void
}

StorageStatus {
  state:         'entering' | 'active' | 'leaving'
  uploadedPiece: number or null
  pendingBytes:  number
  cachedBytes:   number
  lastError?:    { code: string, message: string, at: number }
}

StorageHold {
  id:        string
  rootPiece: number
  pieces:    List<{ index: number, byteLength: number }>
  expiresAt: number                       -- milliseconds since the epoch
}
```

- `DatabaseOptions.storage` must turn the mode on for one database, and `SirannonOptions.storageLimits` must limit all databases of a registry together.
- `uploadPendingBytes` must be at most `maxPendingBytes`.
- `readPieceRange` must return exactly `length` bytes from `offset`, or fail.
- `deletePiece` must succeed when the name and index hold no piece.
- `storageStatus()` must return null for a database without the mode.

---

## Terms

- A **piece** is one object in the store, which a name and an index identify.
- An **upload** is a series of pieces that hold changed pages, changed index blocks, and one root.
- A **root** describes one committed state of the database and points at the index of its pages.
- A root is **complete** when its index locates every page of the database.
- A **pending page** is a page whose newest version is in no root that the node verifies.
- An **absent page** is a page that the local disk lacks.
- A **lineage** identifies one database file, so a key change and a compaction each start another lineage.

---

## Opening

- An open must fail with `INVALID_STORAGE` before it creates or opens a file when an option is invalid or `store` lacks an operation of `PageStore`.
- An open must fail with `STORAGE_UNSUPPORTED` for an in-memory database, for a database opened by a URI path, and when the driver or the file system cannot hold absent pages.
- When `path` holds no file and the store holds a complete root under `name`, the open must use the newest such root and must fetch only the pages that it needs.
- That open must publish a root with a term one higher before its node uploads any other piece.
- That root must record a [hold](#holds) on its piece that lasts 10 minutes, so that an earlier writer finds the piece at the next index that it writes to.
- An open must fail with `STORAGE_CONFLICT` when the store holds only incomplete roots of another node under `name`.
- An open must fail with `STORAGE_CONFLICT` when `path` holds an ordinary database file with pages and the store holds a piece of another database under `name`.
- An open must fail with `STORAGE_CONFLICT` when the local file belongs to another name in the store.
- An open must fail with `STORAGE_CORRUPT` when the store holds pieces but no root under `name`.
- An open without `storage` must fail with `STORAGE_REQUIRED` when the local file has absent pages, and when an unfinished restore into the store is waiting to replace that file.
- An implementation must write the local file in a form that SQLite refuses to open as a database.
- After a restart, an open must keep the pending pages on disk and upload them.

### Opening in a second process

A process can open a stored database with `readOnly` and `storage` while another process, the owner, writes to it.

- A read must return the rows of one commit of the owner, including a commit that the store lacks.
- A reader must leave the files of the owner and the pieces in the store unchanged.
- A reader must fetch absent pages from the store and must keep them apart from the files of the owner.
- `cacheBytes` must limit those pages, although an implementation may keep at least 1,024 of them.
- An open must fail with `STORAGE_UNAVAILABLE` when `path` holds no file.
- An open must fail with `STORAGE_CONFLICT` when `name` differs from the name that the owner uses.
- The owner must record each removal durably where a reader can see it, before it removes the page and again before it frees the page's disk space.
- A reader must discard a page that it reads from the file of the owner when the owner records a removal during that read.
- When the owner replaces the file, a reader must open the new file and execute the statement again.
- When the owner replaces the file during a reader's transaction, the transaction must fail with `TRANSACTION_ERROR`.
- A move into the mode must fail with `STORAGE_CONFLICT` while another process has the ordinary file open.

---

## Reads

- A read must return the rows that the complete file holds at the same commit.
- An implementation must verify each page, index block, and root before it uses it.
- Two reads that need the same absent page at the same time must share one request.
- A fetch must leave the caller's thread free for other work, with at most `readThreads` threads for the reads of one registry.
- An implementation should fetch the interior pages of the database in parallel when it opens a root, and should remove them from disk last.
- An implementation should fetch the next pages of an index lookup or a scan in parallel.
- A read must fail with `STORAGE_UNAVAILABLE` when the store fails or a request passes `requestTimeoutMs`.
- A read must fail with `STORAGE_CORRUPT` when a page or an index block fails its check.
- A read with `localPagesOnly` must send no request to the store, and must fail with `STORAGE_PAGE_ABSENT` when it needs an absent page.
- `executionTimeoutMs` must include the time that a statement waits for a page.

---

## Writes and Uploads

- With `confirmWrites` set to `'disk'`, a write must return once the local disk holds it durably, whatever `synchronous` specifies.
- With `confirmWrites` set to `'store'`, a write must return once a root in the store includes it, and the upload must start without waiting for `uploadIntervalMs`.
- An implementation must start an upload at most `uploadIntervalMs` after a write, and at once when the pending pages reach `uploadPendingBytes`.
- With `uploadOnClose`, a close must upload the pending pages before it returns, and otherwise the registry must upload them once `uploadIntervalMs` passes.
- A close must succeed when the store fails, and must keep the pending pages on disk.
- A registry must retry the uploads of a closed database until the store holds every write or the process ends.
- Each upload must describe exactly one committed state.
- When an open read keeps a checkpoint from copying the whole write-ahead log, the database file must hold exactly one commit after that checkpoint.
- An implementation must write every piece through `writePieceIfAbsent` under an index higher than every index that it finds in use.
- An implementation must write the piece with the root after every other piece of the upload.
- When another writer's piece holds an index with the same or a higher term, an implementation must stop its uploads and writes with `STORAGE_CONFLICT`. It must otherwise use a higher index.
- A writer proves that it is the newest one when it lists the store and finds no such piece, and each upload that it completes within 5 minutes of its last proof is another proof from the start of that upload.
- When the last proof is older than 5 minutes at the end of an upload, a writer must list the store before it reports the upload as complete.
- Each upload must continue from the newest root that the node holds, and it must fail with `STORAGE_CORRUPT` when the store lacks the piece of that root.
- When the pending pages reach `maxPendingBytes` for the database or the registry, the next write must fail with `STORAGE_PENDING_LIMIT` and commit none of its changes.
- `uploadToStorage()` must resolve once the store holds every write that commits before the call.

---

## Removal from Disk

- An implementation must remove only pages that are not pending.
- An implementation must record a page as absent durably before it frees the page's disk space.
- After an unclean stop, an implementation must verify each local page against the index before it treats the page as stored.
- The stored pages on disk must take at most `cacheBytes` for one database, and at most the registry's `cacheBytes` for all databases, apart from the pages of statements that are executing.
- The registry's `cacheBytes` must include the pages of closed databases, and an implementation must remove those pages without opening the database for the caller.
- An implementation must remove the pages of a database that exceeds its limit before the pages of any other database.
- `clearStorageCache()` must remove every stored page that no statement uses, and must return the number of bytes that it frees. `Sirannon.clearStorageCache(path)` must do the same for a closed database.

---

## Removal from the Store

- An implementation must delete a piece only when the newest root, every root that an open read or a backup uses, every root under a hold, and every root that a group member reports use no page or block in it.
- An implementation must rewrite the pages that remain in use when they fill less than half of the pieces that hold them.
- An implementation must delete only pieces in the [stored format](#stored-format-normative).

### Holds

- `holdStorage({ expiresInMs })` must upload every committed write and must return the pieces of a root that includes them.
- An implementation must keep those pieces until `releaseStorageHold(id)` or `expiresAt`, including after a restart and on a new primary.
- When a caller copies each of those pieces to another name or store under the same index, an open of that copy must return the state of the hold.

---

## Moving a Database

`changeStorage(storage: StorageOptions or null)` moves an open database into the mode or out of it. It resolves with the storage status after a move into the mode, and with null after a move out of it.

- Reads and writes must proceed during a move.
- A move into the mode must upload the whole database before it removes a page from disk.
- A move out of the mode must fetch every absent page, must leave a complete SQLite database file, and must leave the pieces in the store.
- An open must resume a move that a restart interrupts. When `path` holds the complete ordinary file of a move out of the mode, an open with `storage` must use that file as an ordinary database, because it can hold later writes than the store.
- For a database in the mode, a call with the same store and name must change the limits and the upload schedule.
- For a database in the mode, a call with another store or name must fail with `STORAGE_CONFLICT`.

---

## Other Features

- A backup must stream every full copy from a root that includes every write that commits before the backup starts, and must leave the cached pages in place.
- On a replica that shares the store name of its primary, a backup must wait for a root of the primary that includes every commit of the replica.
- `restoreBackup` must accept `storage`, and must then write the finished database to the store with at most `cacheBytes` and the pending pages on disk.
- That restore must fail with `STORAGE_CONFLICT` when the store holds a database under `name`, unless `replaceExisting` is true.
- With `replaceExisting`, the earlier database under `name` must serve its nodes until the restore publishes its complete root.
- That restore must keep each root under a hold of the earlier database and the pieces of that root until the hold ends, also when the restored database has another key.
- When the result of the request that stores the complete root is unknown, the restore must fail with `STORAGE_UNAVAILABLE` and keep its local files and its pieces. A repeated restore with the same options must succeed, and an open of the path with `storage` must finish the restore. Until then, a move of the database at that path into the store must fail with `STORAGE_CONFLICT`.
- A key change and a compaction must publish their replacement in one root, and must need no more local disk than `cacheBytes` and the pending pages.
- `maxSizeBytes` must limit the size of the whole database.

---

## Stored Format (Normative)

```text
Piece          = pages and index blocks || directory || root (optional) || trailer
DirectoryEntry = level (uint32) || number (uint32) || byte length (uint32)
Trailer        = term (int64) || writer ID (16 bytes) || directory count (uint32)
                 || root length (uint32) || 'SIRPAGE1'
IndexEntry     = piece (uint32) || offset (uint32) || digest (16 bytes)
InteriorEntry  = page number (uint32) || IndexEntry
PieceRecord    = piece (uint32) || byte length (uint32) || live bytes (uint32)
Hold           = hold ID (16 bytes) || root piece (uint32) || expires at (int64)
Root           = format (uint32) || flags (uint32) || database ID (16 bytes) || lineage (16 bytes)
                 || term (int64) || commit ID (16 bytes) || sequence (int64) || order (int64)
                 || page size (uint32) || database pages (uint32) || index depth (uint32)
                 || index entry (24 bytes) || interior count (uint32) || interior entry (24 bytes)
                 || piece count (uint32) || piece count * PieceRecord
                 || hold count (uint32) || hold count * Hold || proof (32 bytes)
```

- `format` must be 1, and a reader must fail with `STORAGE_CORRUPT` on any other value.
- An implementation must encode every integer in big-endian order.
- An implementation must store the bytes of each page exactly as the database file holds them, including their encryption.
- The pages and index blocks of a piece must take at most 16 MiB, except for a single index block above that size.

**Directory and trailer**

- The directory must hold one entry for each page and index block of the piece, in the order of their bytes from offset zero.
- `level` must be 0 for a page, `0xffffffff` for the interior block, and the level of the block for every other block.
- `number` must be the page number, zero for the interior block, and the position of the block in its level, from zero, for every other block.
- `root length` must be zero in a piece without a root.
- A writer must choose a random `writer ID` each time that it opens the database. Before its first request to store a piece, it must save that ID and the highest index of the request on disk, so that a later open can recognise a piece that arrives late.
- When the disk holds no recorded root of the database, the first piece of an open or of a move into the store may precede that record. That piece must hold only a root, and the writer must save the record before its next request to store a piece. A crash before the record is safe, because the next writer either uses the same index, where the store accepts only one of the two pieces, or finds the earlier piece and uses a higher index.
- The pieces of a restore may precede that record until the restore publishes its complete root. Each of them must have a `term` of zero, which is below the `term` of every open database, so a node that uploads one and finds such a piece uses a higher index.
- When the result of a request to store a piece is unknown, or when the store holds a piece at that index, the writer must compare the whole content of the stored piece with the content of its request before it counts the request as successful.

**Index**

- A block at level 1 must hold the entries of 512 consecutive pages, and each higher block must hold the entries of 512 consecutive blocks. The last block of a level must hold only the entries that exist.
- `index depth` must be the number of block levels, and the root's index entry must point at the single block of the highest level.
- `page size` must be a power of two from 512 to 65,536.
- The entry of SQLite's lock-byte page must be 24 zero bytes.
- The entry of a page that an incomplete root lacks must be 24 zero bytes.
- The interior block must hold one `InteriorEntry` for page 1 and for each page of SQLite page type 2 or 5, in page order.
- When that block needs more than 16,384 entries, a writer must omit it and set `interior count` to zero.
- A page's digest must be the first 16 bytes of SHA-256 over its page number, as a uint32, and its stored bytes.
- A block's digest must be the first 16 bytes of SHA-256 over the block.

**Root**

- Bit 0 of `flags` must be 1 in a complete root, and bit 1 must be 1 in a root of a replacement file that is yet to take the place of the database. A writer must set every other bit to zero.
- `database ID` must be random, except in a coordinated group without page replication. There, it must be the first 16 bytes of SHA-256 over the JSON array of the cluster ID, the group ID, and the node ID, without whitespace. Only a restore may write a root with another `database ID` under a name that is in use.
- `lineage` must be random for each database file.
- The piece records must include every piece that holds a page or an index block of the root, together with the piece that holds the root.
- `live bytes` must be the number of bytes in the piece that the root refers to, and a record with zero live bytes may include a piece that the writer is yet to delete.
- The proof of an encrypted database must be HMAC-SHA-256 over the preceding root bytes, under the 32-byte key that HKDF-SHA-256 derives from the database key with an empty salt and the info `sirannon storage root`.
- The proof of a plaintext database must be SHA-256 over the preceding root bytes.
- In a replication group with page replication, `commit ID` and `sequence` must be the [page position](03-replication.md#page-replication), and `order` must be the position of that commit in the history of the group.
- In every other database, `commit ID` must be random, `sequence` must be the highest change-log sequence, and `order` must be zero.
- For the primary of a storage group, `term` must be the `primaryTerm`. When the store holds a piece of another writer whose `term` is equal or higher, the primary must use one above the highest `term` in the store, so that the uploads of that writer fail.
- A reader without local state must choose the complete root with the highest piece index.

---

## Storage Groups

A storage group is a replication group whose members share one stored database. Each member turns the mode on through its `storage` option, and the coordinator holds no record of the mode.

- The members of a storage group must use the same store and the same `name`.
- A storage group must use [page replication](03-replication.md#page-replication).
- A group without page replication must use a separate `name` for each member, and a member must report `STORAGE_UNSUPPORTED` when it shares its name with the primary of such a group.
- A member with a separate `name` must upload its copy without delaying or refusing a write of the primary.
- In a group without page replication, an in-sync replica that enters the store may replace the earlier copy under its `database ID`. It must keep every piece of that copy until its new root is complete. A primary must report `STORAGE_CONFLICT` when the store holds a complete copy under its `name`.

**Uploads**

- Only the current primary may write or delete pieces under a shared name, and it must prove its authority in the current term before each upload and each deletion.
- Before its first upload in a term, a primary must publish a root with that term from the newest root that it verifies and its pending pages.
- The primary must upload only commits that every voter in the in-sync set acknowledges while the set holds a majority of the voters.
- With `confirmWrites` set to `'store'`, the primary must also meet the write's [write concern](03-replication.md#write-concern).
- A primary that finds a root of a later term must leave that root in place and upload nothing until it proves its authority again.
- A failure of the store must leave the in-sync set and the primary unchanged.

**Replicas**

- After each upload in its term, the primary must send its root to every connected replica that uses the same name.
- A replica must verify that root before it treats a page as stored.
- A replica must use a root only when its file holds the commit of that root and the root has the lineage and at least the `order` of its newest root.
- A voter with absent pages must count towards write concerns, admission, restart proofs, and promotion while its disk holds every commit after the newest root that it verifies.
- A replica should keep the pages on disk that it reads and writes to become the primary, and should fetch them again after they leave the disk, so that the group can promote it during an outage of the store.
- When the store lacks a piece of a replica's newest root, that replica must delete its local files and join as a new replica.
- When that replica holds changes that it cannot read, it must report `STORAGE_PAGE_ABSENT` before it joins.

**Joins and compactions**

- When a replica without a usable copy sends the primary's store name in its sync request, the primary should answer with a root that includes every change of the group.
- That replica must open the root as its copy, and the primary must then send every later commit.
- When the replica cannot use the root, its next sync request must omit the name, and the primary must send a full copy.
- For a replica that uses the same name, the primary must send the root of a compacted file in place of the private copy.

**Closed groups**

- A pooled node must upload the pending pages of a closed group that it leads, whether the pool or the application closes it.
- After it opens a group only for that upload, the primary should close the group again once every in-sync member and every connected member acknowledges its latest write. A disconnected member outside the in-sync set must not delay that close, so that one absent voter leaves places in the pool for the other uploads.
- When a pooled node reopens a group, its verified root and its pending pages must count as its complete copy.

### Moving a group

- `changeStorage` on a member must move the copy of that member alone.
- The primary must publish the first root of the group, and a replica must wait for a root of the primary before it removes a page.
- A member that leaves the mode must keep replicating the group from its complete file.

### Messages

```protobuf
message StorageRoot {
  string group_id     = 1;
  int64  primary_term = 2;
  int64  piece        = 3;
  int64  byte_length  = 4;
  int64  order        = 5;
  string commit_id    = 6;
}
```

- `ReplicationMessage` must carry `StorageRoot storage_root` in field 11.
- `GroupOpen` must carry `optional string storage_name` in field 9, which each peer must set to the name that it uses in the store.
- `SyncRequestPayload` must carry `optional string storage_name` in field 10.
- `SyncCompletePayload` must carry `StorageRoot storage_root` in field 9, which the primary must set only when the replica opens that root as its copy.
- `PagePart` must carry `optional StorageRoot storage_root` in field 13, which the primary must set only in `compact_part`, on a single part with empty `data` and an empty `checksum`.
- `AckPayload` must carry `optional int64 storage_piece` in field 11, which a replica must set to the lowest root piece that it or one of its open reads uses. A replica whose complete copy is an ordinary file must set the field to the piece of the root with which it will enter the store.
- `byte_length` must be the length of the piece that holds the root.
