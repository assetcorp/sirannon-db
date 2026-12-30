# Object storage

In this mode, an object store holds each whole database and the local disk holds the pages in use. Use it when a server hosts more data than its disk can hold, or when a server with an empty disk has to serve every database without a restore. Check that the `.d.ts` files of the version in use declare `StorageOptions` before you write code against it, because earlier releases lack the mode.

## Turn it on

1. Install `better-sqlite3` and `@delali/sirannon-sqlite`. The other drivers fail with `STORAGE_UNSUPPORTED`.
2. Create the driver with `betterSqlite3({ objectStorage: true })`, and add `encryption: true` when the database has a key.
3. Write a `PageStore` for the user's storage with `writePiece`, `writePieceIfAbsent`, `readPiece`, `readPieceRange`, `listPieces`, and `deletePiece`.
4. Open the database with `{ storage: { store, name } }`, and give every database a separate name.

`writePieceIfAbsent` must be one conditional request, such as a write with `If-None-Match: *` that returns `false` on status 412. A check followed by an ordinary write can damage the database.

## Decide with the user

- `confirmWrites: 'disk'`, the default, loses the writes that wait for an upload when a single server loses its disk. Set `confirmWrites: 'store'` or use a replication group when the user has to keep those writes.
- `cacheBytes` and `maxPendingBytes` limit the disk space of one database, while `storageLimits` on the registry limits all of them together.
- Backups need a separate bucket or account, because the store holds only the current state.

## Gotchas

- Tell the user to exclude the bucket from lifecycle rules that expire objects, because only Sirannon can tell which pieces a database needs.
- Call `sirannon.shutdown()` before the process ends so that closed databases upload their waiting writes.
- Set `executionTimeoutMs` on long reads, because an open read delays the uploads. That option needs a driver with `executionTimeouts: true`.
- In a replication group, give every node the same store and name. The group needs feature level 6 or later for this.
- `db.changeStorage(options)` moves an open database into the mode, and `db.changeStorage(null)` moves it out. The second call needs disk space for the whole database.
- Watch `pendingBytes` and `lastError` from `db.storageStatus()`, because writes fail with `STORAGE_PENDING_LIMIT` once the waiting bytes reach `maxPendingBytes`.
