# Sirannon Object Storage Specification

This document defines object storage mode, in which a caller-supplied store holds a whole database and the local disk holds the pages in use and the pages that the store lacks. [02-core.md](02-core.md) defines the database, and [09-failover.md](09-failover.md) defines the groups that [Storage Groups](#storage-groups) extends.

---

## Options

```text
StorageOptions {
  store:             PageStore
  name?:             string             (default: the database's id)
  confirmWrites?:    'disk' | 'store'   (default: 'disk')
  cacheBytes?:       number             (default: 256 MiB, recommended)
  maxPendingBytes?:  number             (default: 1 GiB, recommended)
  uploadIntervalMs?: number             (default: 10_000, recommended)
  requestTimeoutMs?: number             (default: 30_000, recommended)
}

StorageLimits {
  cacheBytes?:       number             (default: 10 GiB, recommended)
  maxPendingBytes?:  number             (default: 10 GiB, recommended)
  parallelRequests?: number             (default: 256, recommended)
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
```

- `DatabaseOptions.storage` must turn the mode on for one database, and `SirannonOptions.storageLimits` must limit all databases of a registry together.
- `readPieceRange` must return exactly `length` bytes from `offset`, or fail.
- `deletePiece` must succeed when the name and index hold no piece.
- `storageStatus()` must return null for a database without the mode.

---

## Terms

- An **upload** is a series of pieces that hold changed pages, changed index blocks, and one root.
- A **root** describes one committed state of the database and points at the index of its pages.
- A **pending page** is a page whose newest version is in no root that the node verifies.
- An **absent page** is a page that the local disk lacks.

---

## Opening

- An open must fail with `INVALID_STORAGE` before it creates or opens a file when an option is invalid or `store` lacks an operation of `PageStore`.
- An open must fail with `STORAGE_UNSUPPORTED` for an in-memory database, for a database opened by a URI path, and when the driver or the file system cannot hold absent pages.
- When `path` holds no file and the store holds a root under `name`, the open must use that root and must fetch only the pages that it needs.
- An open without `storage` must fail with `STORAGE_REQUIRED` when the local file has absent pages.
- An implementation must write the local file in a form that SQLite refuses to open as a database.
- Outside a replication group, a node that opens a root without local state must use a term one higher than the root's term.

---

## Reads

- A read must return the rows that the complete file holds at the same commit.
- An implementation must verify each page, index block, and root before it uses it.
- Two reads that need the same absent page at the same time must share one request.
- A fetch must leave the caller's thread free for other work.
- An implementation should fetch the interior pages of the database in parallel when it opens a root, and should remove them from disk last.
- An implementation should fetch the next pages of an index lookup or a scan in parallel.
- A read must fail with `STORAGE_UNAVAILABLE` when the store fails or a request passes `requestTimeoutMs`.
- A read must fail with `STORAGE_CORRUPT` when a page or an index block fails its check.
- `executionTimeoutMs` must include the time that a statement waits for a page.

---

## Writes and Uploads

- With `confirmWrites` set to `'disk'`, a write must return once the local disk holds it durably, whatever `synchronous` specifies.
- With `confirmWrites` set to `'store'`, a write must return once a root in the store includes it, and the upload must start without waiting for `uploadIntervalMs`.
- An implementation must upload pending pages at least every `uploadIntervalMs` and when the database closes.
- A close must succeed when the store fails, and must keep the pending pages on disk for the next open.
- Each upload must describe exactly one committed state.
- An implementation must write every piece through `writePieceIfAbsent` under an index higher than every index that it finds in use.
- An implementation must write the piece with the root last.
- When another piece holds the index, an implementation must stop its uploads and writes with `STORAGE_CONFLICT` if that piece's root has a higher term, or the same term and another writer ID. It must otherwise use a higher index.
- When the pending pages reach `maxPendingBytes` for the database or the registry, the next write must fail with `STORAGE_PENDING_LIMIT` and commit none of its changes.

---

## Removal from Disk

- An implementation must remove only pages that are not pending.
- An implementation must record a page as absent durably before it frees the page's disk space.
- After an unclean stop, an implementation must verify each local page against the index before it treats the page as stored.
- The stored pages on disk must take at most `cacheBytes` for one database, and at most the registry's `cacheBytes` for all databases, apart from the pages of statements that are executing.
- An implementation must remove the pages of a database that exceeds its limit before the pages of any other database.

---

## Removal from the Store

- An implementation must delete a piece only when the newest root, every root that an open read uses, and every root that a group member reports use no page or block in it.
- An implementation must rewrite the pages that remain in use when they fill less than half of the pieces that hold them.
- An implementation must delete only pieces in the [stored format](#stored-format-normative).

---

## Moving a Database

`changeStorage(storage: StorageOptions or null)` moves an open database into the mode or out of it. It resolves with the storage status after a move into the mode, and with null after a move out of it.

- Reads and writes must proceed during a move.
- A move into the mode must upload the whole database before it removes a page from disk.
- A move out of the mode must fetch every absent page, must leave a complete SQLite database file, and must leave the pieces in the store.
- An open must resume a move that a restart interrupts.

---

## Other Features

- A backup must stream every full copy and must leave the cached pages in place.
- `restoreBackup` must accept `storage`, and must then write the finished database to the store with at most `cacheBytes` and the pending pages on disk.
- A key change and a compaction must publish their replacement in one root, and must need no more local disk than `cacheBytes` and the pending pages.
- `maxSizeBytes` must limit the size of the whole database.

---

## Stored Format (Normative)

```text
Upload        = pages || index blocks || root || root length (uint32) || 'SIRPAGE1'
IndexEntry    = piece (uint32) || offset (uint32) || digest (16 bytes)
InteriorEntry = page number (uint32) || IndexEntry
Root          = format (uint32) || database ID (16 bytes) || term (int64) || writer ID (16 bytes)
                || commit ID (16 bytes) || sequence (int64) || page size (uint32) || database pages (uint32)
                || index depth (uint32) || index entry (24 bytes)
                || interior count (uint32) || interior entry (24 bytes) || proof (32 bytes)
```

- `format` must be 1, and a reader must fail with `STORAGE_CORRUPT` on any other value.
- An implementation must encode every integer in big-endian order.
- An implementation must store the bytes of each page exactly as the database file holds them, including their encryption.
- A piece must hold at most 16 MiB of pages.
- A lowest index block must hold the entries of 512 consecutive pages, and each higher block must hold the entries of 512 consecutive blocks. The last block of a level must hold only the entries that exist.
- `index depth` must be the number of block levels, and the root's index entry must point at the single block of the highest level.
- The entry of SQLite's lock-byte page must be 24 zero bytes.
- The interior block must hold one `InteriorEntry` for page 1 and for each page of SQLite page type 2 or 5, in page order.
- A page's digest must be the first 16 bytes of SHA-256 over its page number, as a uint32, and its stored bytes.
- A block's digest must be the first 16 bytes of SHA-256 over the block.
- The proof of an encrypted database must be HMAC-SHA-256 over the preceding root bytes, under the 32-byte key that HKDF-SHA-256 derives from the database key with an empty salt and the info `sirannon storage root`.
- The proof of a plaintext database must be SHA-256 over the preceding root bytes.
- In a replication group, `term` must be the `primaryTerm`, and `commit ID` and `sequence` must be the [page position](03-replication.md#page-replication).
- Outside a replication group, `commit ID` must be random and `sequence` must be the highest change-log sequence.
- A reader without local state must choose the highest term, and within that term the highest piece index that holds a root.

---

## Storage Groups

A storage group is a replication group whose members share one stored database.

- The coordinator must restrict storage groups to feature level 8 or higher.
- The group's state must record the store name and the database ID.
- A member must refuse to start with `STORAGE_REQUIRED` when its `storage` option is absent or has another name than the group's state records.
- Only the current primary may write or delete pieces, and it must prove its authority in the current term before each upload and each deletion.
- The primary must upload only commits that every voter in the in-sync set acknowledges while the set holds a majority of the voters.
- With `confirmWrites` set to `'store'`, the primary must also meet the write's [write concern](03-replication.md#write-concern).
- After each upload, the primary must send its root to each replica that acknowledges the root's commit.
- A replica must verify that root before it treats a page as stored.
- A voter with absent pages must count towards write concerns, admission, restart proofs, and promotion while its disk holds every commit after the newest root that it verifies.
- A failure of the store must leave the in-sync set unchanged.
- A new primary must build its first upload from the newest root that it verifies and its pending pages.
- A primary that finds a root with a higher term must stop accepting writes with `AUTHORITY_LOST`.
- A full copy must consist of a root and one snapshot of every page that differs from it.
- A member that needs a deleted piece must request a full copy.
- When a pooled node reopens a group, its verified root and its pending pages must count as its complete copy.

### Moving a group

- `changeStorage` must fail with `TOPOLOGY_ERROR` on a member other than the primary.
- The primary must refuse a move unless every member holds a live session that registers level 8 and the same store name.
- To move a group into the mode, the primary must publish the first root and then record the store name in the group's state in one coordinator write.
- A member must remove pages only after it reads that state.
- To move a group out of the mode, each member must fetch every absent page and report completion before the primary clears the store name in one coordinator write.
- A new primary must resume the move that the coordinator records.

### Messages

```protobuf
message StorageRoot {
  string group_id     = 1;
  int64  primary_term = 2;
  string commit_id    = 3;
  int64  sequence     = 4;
  int64  piece        = 5;
  bytes  proof        = 6;
}
```

- `ReplicationMessage` must carry `StorageRoot storage_root` in field 11.
- `GroupOpen` must carry `optional bool storage` in field 9, and both peers must set it to true for a storage group.
- `PagePart` must carry `optional int64 storage_piece` in field 13, and the primary must set it on a snapshot to the piece of the root that the snapshot follows.
- `AckPayload` must carry `optional int64 storage_piece` in field 9, and the replica must set it to the lowest root piece that it or one of its open reads uses.
- Both peers must include `storage_piece` after field 8 in the [page transfer](04-transport.md#page-transfers) checksum when it is present.
- The receiver must verify that the root and the snapshot together hold every page except the lock-byte page.
