# Object storage

Sirannon can keep a whole database in object storage and use the local disk as a cache for the pages in use. A server can then host more databases than its disk can hold, because a database that nobody queries needs no space there. When a request arrives for such a database, Sirannon fetches only the pages that the query needs.

You turn the mode on for each database through its `storage` option. A database without that option keeps its whole file on the local disk.

## Open a database in the mode

The mode needs the better-sqlite3 driver and Sirannon's build of SQLite, so install both packages beside the library:

```bash
pnpm add -E @delali/sirannon-db better-sqlite3 @delali/sirannon-sqlite
```

Create the driver with `objectStorage: true`, and pass a store and a name when you open the database:

```ts
import { mkdir } from 'node:fs/promises'
import { Sirannon } from '@delali/sirannon-db'
import { betterSqlite3 } from '@delali/sirannon-db/driver/better-sqlite3'

await mkdir('./data', { recursive: true })
const sirannon = new Sirannon({ driver: betterSqlite3({ objectStorage: true }) })
const orders = await sirannon.open('orders', './data/orders.db', {
  storage: { store: s3Store, name: 'shops/lagos/orders' },
})

await orders.execute('CREATE TABLE IF NOT EXISTS orders (id INTEGER PRIMARY KEY, total INTEGER NOT NULL)')
await orders.execute('INSERT INTO orders (total) VALUES (?)', [4200])
```

When the path holds no file and the store holds a database under that name, `open` uses the newest state in the store. A server with an empty disk can therefore serve every database again, and it needs no restore first.

When you leave out `name`, Sirannon uses the identifier that you pass to `open`. Give every database a separate name, because an open fails with `STORAGE_CONFLICT` when the store holds another database under the same name.

The local file is a cache in this mode, so SQLite tools refuse to open it. Sirannon also refuses it with `STORAGE_REQUIRED` when you leave out the `storage` option. To get an ordinary SQLite file, take a [backup](#backups-and-restores) or [move the database out of the mode](#move-a-database-in-or-out).

The mode works on Linux, macOS, and Windows, on a file system that can free a range of bytes inside a file. On any other file system, `open` fails with `STORAGE_UNSUPPORTED`. In-memory databases, databases that you open by a `file:` URI, and the other drivers fail with the same code.

## Supply a store

Sirannon includes no storage client, so you write the calls to your store. A `PageStore` is a [backup destination](backups.md#supplying-a-destination) with `writePieceIfAbsent` and two more functions, so one client can serve both uses:

```ts
import type { PageStore } from '@delali/sirannon-db'

const s3Store: PageStore = {
  ...s3Destination,
  async writePieceIfAbsent(name, index, bytes) {
    try {
      await s3.send(new PutObjectCommand({ Bucket, Key: `${name}/${index}`, Body: bytes, IfNoneMatch: '*' }))
      return true
    } catch (err) {
      if ((err as { $metadata?: { httpStatusCode?: number } }).$metadata?.httpStatusCode === 412) return false
      throw err
    }
  },
  async readPieceRange(name, index, offset, length) {
    const Range = `bytes=${offset}-${offset + length - 1}`
    const object = await s3.send(new GetObjectCommand({ Bucket, Key: `${name}/${index}`, Range }))
    return new Uint8Array(await object.Body.transformToByteArray())
  },
  async deletePiece(name, index) {
    await s3.send(new DeleteObjectCommand({ Bucket, Key: `${name}/${index}` }))
  },
}
```

`writePieceIfAbsent` must be one conditional request to the store. Sirannon depends on it to detect a second server that writes to the same database, so a check followed by an ordinary write can damage the database. The [backups guide](backups.md#supplying-a-destination) lists the conditional write that each store offers.

`readPieceRange` must return exactly the bytes that Sirannon asks for. `deletePiece` must succeed when the store holds no such piece. Keep every piece until Sirannon deletes it, which means that a lifecycle rule that expires objects in the bucket will destroy databases.

Sirannon never changes a piece after it writes it. Each upload adds pieces with the changed pages and one record, called a root, that describes a complete state of the database. Sirannon checks every page against a digest in that state before a query can use it.

## When a write is safe

With the default, `confirmWrites: 'disk'`, a write returns once the local disk holds it durably, and Sirannon uploads it later. A crash or a restart of the process therefore loses no confirmed write. However, a single server that loses its disk also loses the writes that wait for an upload. Those are usually the writes of the last `uploadIntervalMs` and of the upload in progress, but an outage of the store adds every write from its start.

You can close that gap in two ways. In a [replication group](#replication-groups), the other servers hold the waiting writes. On a single server, set `confirmWrites: 'store'`, which makes each write wait until the store holds it. Such a write takes at least one request to the store, and it fails with `STORAGE_UNAVAILABLE` while the store is out of reach. The local disk can hold that write even though the call fails, so a later upload can deliver it. Read the row before you repeat a write that is unsafe to apply twice.

`await orders.uploadToStorage()` uploads the waiting writes at once and resolves when the store holds all of them.

After a single server loses its disk, a subscriber can hold changes that the store lacks. A server that opens the database from the store therefore starts a new epoch, and it answers a cursor from the earlier epoch with [`resync: true`](server.md#websocket-messages) so that the client reads its tables again.

Outside a replication group, let one server at a time write to a database. When a second server with an empty disk opens the same name, it takes over the database, and the next upload of the first server fails with `STORAGE_CONFLICT`. With `confirmWrites: 'disk'`, the first server can confirm writes until that upload, and the store will never hold them. Close the database on the first server before you open it on another one.

### During an outage of the store

With `confirmWrites: 'disk'`, reads of pages on disk and writes work while the store is out of reach. A read that needs another page fails with `STORAGE_UNAVAILABLE`. A write can also need a page that is only in the store, in which case it fails with the same code.

The waiting writes occupy disk space until the store returns. At `maxPendingBytes`, which is 1 GiB for one database by default, the next write fails with `STORAGE_PENDING_LIMIT` and changes nothing. Uploads start again without any action from you once the store answers.

## Choose the limits

| Setting | Default | What it controls |
| --- | --- | --- |
| `cacheBytes` | 256 MiB | The uploaded pages that one database can keep on disk |
| `maxPendingBytes` | 1 GiB | The bytes of one database that can wait for an upload |
| `uploadPendingBytes` | Half of `maxPendingBytes` | The waiting bytes that start an upload before the interval passes |
| `uploadIntervalMs` | 10 seconds | The longest wait before an upload starts |
| `uploadOnClose` | `true` | Whether `close()` uploads the waiting writes before it returns |
| `requestTimeoutMs` | 30 seconds | The longest that one request to the store can take |

`storageLimits` on the registry limits all databases together, including closed ones whose pages remain on disk:

```ts
const sirannon = new Sirannon({
  driver: betterSqlite3({ objectStorage: true }),
  storageLimits: { cacheBytes: 200 * 1024 ** 3, maxPendingBytes: 50 * 1024 ** 3, readThreads: 64 },
})
```

The two limits are separate, so plan disk space for the sum of `cacheBytes` and `maxPendingBytes`. When the registry reaches its cache limit, Sirannon removes the pages that no query needs, and it starts with any database that exceeds its limit. One large scan therefore leaves the cached pages of the other databases in place.

On Windows, the file system frees the space inside a file in blocks of 64 KiB, so Sirannon counts and removes whole blocks there. One cached page can therefore count as 64 KiB, and a server on Windows can need a larger `cacheBytes` for lookups of single rows.

Each read holds one of the registry's `readThreads` while it waits for the store. The default is 16, so raise it when many databases can wait for the store at the same time.

A shorter `uploadIntervalMs` leaves fewer writes at risk on a single server, but it also sends more requests to the store, which most providers charge for. Raise the interval in a replication group, where the other servers hold the waiting writes.

You can change every limit of an open database, other than its store and its name, by passing the new options to `changeStorage`. An option that you leave out returns to its default:

```ts
await orders.changeStorage({ store: s3Store, name: 'shops/lagos/orders', cacheBytes: 64 * 1024 ** 2 })
```

## Read without a request to the store

A dashboard or a background job can read a database without paying for requests or waiting for them. Pass `localPagesOnly: true`, and the read fails with `STORAGE_PAGE_ABSENT` when it needs a page that the disk lacks:

```ts
const totals = await orders.query('SELECT sum(total) AS total FROM orders', [], { localPagesOnly: true })
```

Set a time limit on each query that can scan a large table. SQLite has to keep the state that an open read uses, so a read that lasts for minutes delays the uploads for that long, in whichever process it executes.

## Check the state of a database

`storageStatus()` returns `null` for a database that is on the local disk alone, and otherwise it returns these fields:

```ts
const status = orders.storageStatus()

status?.state         // 'entering', 'active', or 'leaving'
status?.pendingBytes  // the bytes that wait for an upload
status?.cachedBytes   // the uploaded bytes on disk
status?.uploadedPiece // the newest piece that describes a complete database
status?.lastError     // the last failure of an upload or a fetch, until the store answers again
```

Alert on `pendingBytes` and `lastError`, because a store that refuses writes shows there before a write fails.

`await orders.clearStorageCache()` removes the uploaded pages from disk and returns the number of bytes that it frees. For a closed database, call `await sirannon.clearStorageCache('./data/orders.db')`.

## Move a database in or out

`changeStorage` moves an open database, and reads and writes continue during the move:

```ts
await orders.changeStorage({ store: s3Store, name: 'shops/lagos/orders' })
await orders.changeStorage(null)
```

A move into the mode uploads every page before it removes any page from the disk. A move out of the mode fetches every page and leaves an ordinary SQLite file, so make sure that the disk has space for the whole database. The pieces remain in the store after that move, and you can delete them once you have no use for them.

When the store fails during a move into the mode, `changeStorage` fails with `STORAGE_UNAVAILABLE` and the database keeps working from the disk. Sirannon tries the upload again in the background, and a repeated call with the same options resolves once the move ends.

After the move, pass the matching `storage` option at the next `open`, or leave it out for a database that is out of the mode. When a restart interrupts a move, open the database with the same `storage` option and Sirannon will finish the move. After a move out of the mode, that open can return an ordinary database, for which `storageStatus()` returns `null`.

A move into the mode fails with `STORAGE_CONFLICT` while another process has the file open.

## Copy a database inside the store

`holdStorage` uploads the waiting writes and keeps that state in the store until the hold ends. You can copy its pieces with the store's copy operation, so the data never passes through your server:

```ts
const hold = await orders.holdStorage({ expiresInMs: 60 * 60 * 1000 })
try {
  for (const { index } of hold.pieces) {
    if (index !== hold.rootPiece) await copyObject(`shops/lagos/orders/${index}`, `shops/test/orders/${index}`)
  }
  await copyObject(`shops/lagos/orders/${hold.rootPiece}`, `shops/test/orders/${hold.rootPiece}`)
} finally {
  await orders.releaseStorageHold(hold.id)
}
```

Copy the root piece last, because an open uses the newest root that it finds. After the copy, open `shops/test/orders` as a separate database. The hold ends at `expiresAt` when you never release it, so choose a time that is longer than the copy takes.

## Close databases without waiting for the store

`close()` uploads the waiting writes before it returns. A server that closes idle databases to free memory can set `uploadOnClose: false`, after which `close()` leaves those writes on disk and the registry uploads them once `uploadIntervalMs` passes. A close succeeds during an outage with either setting, because the writes are safe on disk.

Call `sirannon.shutdown()` before the process ends, because it uploads what closed databases have waiting. After a crash, Sirannon uploads those writes when you open the database again.

## Read from a second process

A second process on the same machine can open the same path for reads, which keeps a heavy report away from the process that serves your customers:

```ts
const orders = await sirannon.open('orders', './data/orders.db', {
  readOnly: true,
  storage: { store: s3Store, name: 'shops/lagos/orders' },
})
```

The reader returns the newest commits of the first process, including commits that the store lacks. It keeps the pages that it fetches apart from the files of the first process, and `cacheBytes` limits them. However, a reader can keep up to 1,024 fetched pages whatever that limit says, which is 4 MiB at SQLite's default page size.

These rules apply to a reader:

- The first process must open the database before a reader does, because the reader needs the files that the first process creates.
- The reader must pass the same store and name as the first process.
- One process must use separate registries when it needs both a writer and a reader on one path.
- After a key change, a reader needs the new key at its next open.
- `backup()` fails on a reader, so take backups in the first process.

## Encryption

Create the driver with both options to keep only ciphertext in the store and on the disk:

```ts
const sirannon = new Sirannon({ driver: betterSqlite3({ objectStorage: true, encryption: true }) })
const ledger = await sirannon.open('ledger', './data/ledger.db', {
  encryption: { key: loadLedgerKey },
  storage: { store: s3Store, name: 'ledger' },
})
```

Every page has the same encryption in the store as in the file, so somebody who can read your bucket sees ciphertext. They can also see the number of pages and the time of each upload. `changeEncryption` works in this mode and uploads the whole database under the new key. The [encryption guide](encryption.md) explains the key.

## Backups and restores

The store holds the current state of a database, and a mistaken `DELETE` is part of that state. Keep [backups](backups.md) in a separate bucket or account so that you can return to an earlier moment, and so that the loss of one bucket leaves you with a copy. Backups work as they do for any other database, and a full copy reads the store without filling the disk.

`restoreBackup` accepts `storage`, which writes the restored database to the store:

```ts
import { restoreBackup } from '@delali/sirannon-db/backup'

await restoreBackup({
  destination: s3Destination,
  driver: betterSqlite3({ objectStorage: true }),
  destPath: './data/orders.db',
  storage: { store: s3Store, name: 'shops/lagos/orders' },
  replaceExisting: true,
})
```

Without `replaceExisting`, the restore fails with `STORAGE_CONFLICT` when the store holds a database under that name. A restore over a database keeps the pieces of its [holds](#copy-a-database-inside-the-store) until each hold ends, whichever key the restored database has.

The store can fail at the last step of a restore, so that Sirannon cannot tell whether the store holds the result. The restore then fails with `STORAGE_UNAVAILABLE` and keeps what it stores. Repeat the restore with the same options, or open the database at `destPath` with the same `storage` options, to finish it. Until then, Sirannon refuses to open that path without `storage`, because the finished restore replaces the file there.

## Replication groups

In a [replication group](replication.md#host-many-databases-on-one-node), give every node the same store and the same name. The group then keeps one copy of the database in the store. Only the primary uploads, and it uploads only the writes that the in-sync voters confirm. When a node with an empty disk joins the group, it opens that copy, so the primary sends it only the later writes.

A group needs page replication for this, which starts at feature level 6. On a group at a lower level, give each node a separate name. You can also choose a separate name for each node at any level, which stores one copy for each of them. Two replicas that share a name different from the primary's upload over each other, so never configure that.

`confirmWrites: 'store'` applies on top of the write concern. The write returns once the replicas that its write concern requires and the store both hold it.

An outage of the store changes no primary and removes no replica from the in-sync set. The primary confirms writes through its replicas as usual, up to `maxPendingBytes`. When the primary fails during the outage, a replica can take over, because each replica keeps the pages for that on disk. The new primary then follows [the rules for an outage](#during-an-outage-of-the-store), so a read or a write that needs an absent page fails with `STORAGE_UNAVAILABLE`.

Some operations work differently in a group:

- `changeStorage` moves only the node that you call it on, so call it on each node. The primary has to enter the mode first, because a replica waits for an upload of the primary before it removes any page.
- `changeEncryption` fails with `REPLICATION_ACTIVE` on every member that a `ReplicationNode` hosts, including a member with a separate name in the store. A group that shares one name also keeps one key, because every node installs the same encrypted pages. To use another key, restore a backup with `asNewDatabase: true`, change the key of that database, and [start a new group](replication.md#starting-a-group-from-a-backup) from it under another name in the store.
- Call `uploadToStorage`, `holdStorage`, and `releaseStorageHold` on the primary. A replica with the primary's name refuses them with `STORAGE_UNSUPPORTED`.
- A replica that is away for long can find that the store lacks pieces of its old state. It then deletes its local files and joins the group again from the newest state, which needs the store to be in reach.
- A connected replica whose copy keeps failing, for example on a full disk, can delay the deletion of old pieces. The database is safe, but you pay for the storage of those pieces. The replica reports each failure in a `replication-error` event, so correct the cause that the event gives. When that has to wait, stop the replica, and the primary will delete the old pieces after a later upload.
- An engine that you create without a `ReplicationNode` needs a separate name in the store for each node. Create it with `new ReplicationEngine(db, config)`, because the engine refuses a separate writer connection in this mode with `STORAGE_UNSUPPORTED`.

A [replication pool](replicated-writes.md#open-replicated-databases-on-demand) uploads the waiting writes of each group that closes on the primary, including a group whose database you close directly. It opens the group again for that upload when it has to, and the upload counts towards `maxOpen`. After a restart of the process, the upload waits for the next open of the group.

## Errors

The [errors guide](errors.md#object-storage) lists each code of this mode with the action to take. The [configuration reference](configuration.md#storageoptions) lists every option.
