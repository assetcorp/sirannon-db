# Core engine

The core entry point, `@delali/sirannon-db`, contains the database registry, the connection pools, and every operation on a local SQLite file. The [package README](../packages/ts/README.md) has installation, the first query, and change data capture, while this guide has the rest.

## Bulk load

`bulkLoad` executes the whole batch in one transaction under relaxed durability, then restores the configured level. Use it for imports that you can repeat after a crash.

```ts
const summary = await db.bulkLoad('INSERT INTO events (id, payload) VALUES (?, ?)', rows, { durability: 'off' })
```

On the client, `loadAll` splits an iterable into batches and checkpoints the WAL once at the end:

```ts
const summary = await db.loadAll('INSERT INTO events (id, payload) VALUES (?, ?)', rowStream, {
  batchSize: 5000,
  durability: 'off',
})
```

## Checkpoint

`checkpoint()` copies the write-ahead log into the database file and empties the log:

```ts
const result = await db.checkpoint()
if (!result.emptied) console.warn('The checkpoint is busy; try again after other database activity ends.')
```

Sirannon performs the checkpoint on the writer under the writer lock, so it waits for the writes in progress. A reader that has an open transaction can prevent SQLite from emptying the log, in which case `checkpoint()` reports `busy: true`. Without backups, each try reports busy without waiting for the reader. Call it again once the reader finishes. When another connection holds the checkpoint lock, SQLite reports no counts, so both counts are zero and `busy` is true.

Use `backup()` to make a consistent copy while writes continue, because a successful checkpoint allows later writes to begin a new log before a separate file copy finishes.

On a database opened with the `backups` option, `checkpoint()` takes a turn of the backup cycle, because the cycle has to capture the log before any checkpoint. It fails with `BACKUP_ERROR` when the cycle skips that turn, as it does while the replication group is out of reach.

`query` and `execute` refuse `PRAGMA wal_checkpoint` with `FORBIDDEN_SQL`. A checkpoint on a reader connection can return a backup copy to its first page, and on a database with backups, a checkpoint outside the cycle can discard log frames that no backup contains yet.

## Change-log retention

Sirannon records every change to a watched table in the `_sirannon_changes` table, which subscriptions, live queries, replication, and device sync all read. It deletes a change once the change is older than `cdcRetention`, which is one hour by default, whether or not anybody subscribes to the database:

```ts
const db = await sirannon.open('orders', './orders.db', { cdcRetention: 15 * 60_000 })
```

When you rename a watched table or one of its columns, Sirannon records the later changes under the new name. Subscribe with `db.on` to the table's new name to receive those changes. The new name can hold only letters, digits, and underscores, and it can't start with a digit, because Sirannon refuses any other name for a watched table with `CDC_ERROR`. To rebuild a watched table, use a migration, because Sirannon keeps recording the changes of a table that a migration replaces under the same name. When you drop a watched table outside a migration, call `db.watch` again for the table that replaces it.

Sirannon deletes the oldest changes first, in short transactions that let other writes commit between them. A log that already contains millions of changes therefore empties in the background after you open the database. With the default window, Sirannon looks for expired changes at most once a minute, and it sets no timer while the log is empty.

A server's `cdcRetentionMs`, `deviceCursorRetentionMs`, and `maxChangesHeldForDevice` apply to each database that you open without the matching option. When any of them differs from its default, or when the server accepts device sync, Sirannon also stores them in the database file. They therefore apply after the server closes, after a restart, and in a second process that opens the same file without a server, until a server with other settings serves the file. For the first minute after a process starts its first server, the longer of the stored window and the new window applies, so that a second server with a longer window can start too.

When the file holds no settings from a server and you open it without `cdcRetention`, Sirannon waits for a minute before it deletes anything, so that your server can start first. It waits in the same way when the file holds device cursors and you leave out `deviceCursorRetention` or `maxChangesHeldForDevice`. When you close the database within that minute, Sirannon deletes expired changes only if an earlier close, at least an hour before, already found some.

Sirannon keeps an expired change for as long as a reader needs it:

- A subscriber in this process holds each change that it has yet to receive.
- A replica holds each change that it has yet to confirm, as the [replication guide](replication.md#how-long-does-the-primary-keep-changes-for-an-offline-replica) explains.
- A device holds each change above the position that it last acknowledged, up to the limits that `deviceCursorRetention` and `maxChangesHeldForDevice` set.
- On a device, each local change stays in the log until the device pushes it to the server.

When five tries in a row to delete expired changes fail, for example because another process holds the write lock, Sirannon calls the `onChangeLogFailure` [metrics callback](#hooks-and-metrics) with the error, so that you learn that the log grows. It goes on trying after that.

On a database that replicates or syncs with devices, Sirannon also stores the time of the last write to each column of a row, so that an older change from a device loses to a newer write. A row takes one entry when most of its columns share a write time, and one more for each column with a different time. These entries take space for as long as the row exists. When Sirannon deletes the change that records the row's delete from the log, it keeps one entry for that row, with the time of the delete, and removes the others.

Version 0.5.8 and earlier releases store one entry for each column of each row. When you open such a database on a later release, Sirannon converts those entries in short transactions, while your application goes on reading and writing. The space goes to the file's free pages, so call `compact()` afterwards to shrink the file. After the conversion starts, an earlier release refuses each change from a device and each write on a replication primary with an SQLite error, and it can keep expired changes in the log. If you may need to return to that release, back the database up before you upgrade. In a replication group with page replication, the conversion waits until you [raise the group to feature level 7](replication.md#host-many-databases-on-one-node).

SQLite puts the pages of the deleted changes on the file's list of free pages and uses them for later writes, so the file keeps its size. Call `compact()` to shrink a file after a large log empties.

## Compaction

`compact()` shrinks the database file to the pages that contain data, while your application goes on reading and writing:

```ts
const { bytesBefore, bytesAfter } = await db.compact()
```

Sirannon copies the database to a new file under its current key, with the same steps that [`changeEncryption`](encryption.md#encrypt-change-the-key-of-or-decrypt-a-database-that-is-open) takes, and then replaces the original file. Writes wait for the last changes and the file switch. Because Sirannon writes a second copy of the database before it removes the original, keep enough free disk space for that copy. Each row has the same rowid in the new file as in the original. When you back the database up with a backup cycle, Sirannon begins a new chain with a full copy at the next capture.

Version 0.5.8 and earlier releases can leave an entry in the file for each column of a deleted row. `compact()` removes those entries before it copies the database, together with every entry of a table that the database does not contain. It keeps the entries of a row whose delete is in the change log, and the entries that an earlier release recorded in the same transaction as the delete. Once every node of a replication group has a later version, compact the group again to get that space back.

From feature level 6, [compact the primary](replication.md#compact-a-node) once. The replicas keep confirming writes while they copy the smaller file. The call returns the sizes on the primary after the participating replicas confirm the switch. If the call fails after the switch, the primary keeps the new file.

When Sirannon watches a table without a primary key, the change log records each change to that table under the row's SQLite rowid. Because SQLite's `VACUUM` can give those rows new rowids, Sirannon refuses a `VACUUM` without `INTO` with `FORBIDDEN_SQL` while it watches such a table, so call `compact()` in its place.

Sirannon can compact a database file on disk that the better-sqlite3 or Expo driver opens. On node:sqlite, Bun, and wa-sqlite, and for an in-memory database or a `file:` URI path, `compact()` fails with `COMPACTION_UNSUPPORTED`. It also fails with one of these codes, and leaves the original file in place:

| Code | When |
| --- | --- |
| `COMPACTION_IN_PROGRESS` | Another compaction on the same database has not finished |
| `ENCRYPTION_CHANGE_IN_PROGRESS` | A key change on the same database has not finished |
| `COMPACTION_ABORTED` | The schema changes during the copy, Sirannon cannot apply a write exactly, or an in-sync replica lacks support for live compaction |
| `READ_ONLY` | The database is open read-only |
| `REPLICATION_ACTIVE` | The database has an active replication engine and is a replica or belongs to a group below feature level 6 |

## Column details and capped reads

`queryWithColumns` returns the details of every result column, together with each row as an array of values in column order. A row from `query` is an object keyed by column name, which loses a value or its place in two cases: when a join selects both `a.id` and `b.id`, the second value replaces the first, and JavaScript moves a column named `"1"` ahead of the others. Because an array has one slot for each column, `queryWithColumns` returns every value in the order that the statement selects it. Sirannon performs the read on the same connections as `query`, with the same hooks, metrics, row counts, read concern, and integer handling, and it refuses every statement that `query` refuses:

```ts
const { columns, rows, truncated } = await db.queryWithColumns(
  'SELECT o.id, c.id, o.total FROM orders o JOIN customers c ON c.id = o.customer_id',
  [],
  { maxRows: 1000, maxBytes: 4 * 1024 * 1024 },
)
```

Each entry of `columns` has five fields: `name`, `declaredType`, `table`, `column`, and `database`. Sirannon sets the last four to `null` for a column that an expression such as `count(*)` produces, and it sets any field to `null` when the driver can't report that field:

| Driver | Fields that it reports |
| --- | --- |
| better-sqlite3 | All five |
| node:sqlite | All five |
| Bun | `name` and `declaredType` |
| wa-sqlite and Expo | `name` |

Set `maxRows` and `maxBytes` to a whole number from 0 to 2^53-1, because Sirannon refuses any other value with `INVALID_READ_LIMIT` before SQLite reads a row. When you set a limit, Sirannon steps through the result one row at a time and stops at whichever limit the rows reach first, so a recursive query that has no end returns as well. Sirannon then sets `truncated` to `rows` or `bytes`, and it sets `truncated` to `null` when the result contains every row. To tell a stopped read apart from a complete one, Sirannon reads one row past `maxRows`.

Sirannon counts 8 bytes towards `maxBytes` for every value, so a result of many NULL or empty values reaches the limit too. On top of those 8 bytes, it adds the length of the UTF-8 encoding of each TEXT value and the length of each BLOB. Sirannon leaves out the first row that takes the total past `maxBytes`, so the result contains at most `maxBytes` bytes by that count. A read with `maxRows: 0` returns the column details and no rows.

Without limits, Sirannon fetches every row in one driver call, as `query` does, while a read with a limit keeps in memory only the rows that Sirannon returns. On better-sqlite3 and Bun, each step of that read can take longer than one row of the single call. On Bun, `queryWithColumns` fails with `COLUMN_DETAILS_UNSUPPORTED` when a read with a limit returns two columns of the same name, because bun:sqlite steps through rows only as objects keyed by column name, where one key can store only one of the two values. Give each column a distinct name with `AS`, or read without limits.

### Inside a transaction

A `transaction` callback can call `tx.queryWithColumns` with the same `maxRows` and `maxBytes` limits. The call executes on the transaction's connection, so it sees every write that the callback has made and not yet committed, and it accepts a write that returns rows, such as an `INSERT` with a `RETURNING` clause:

```ts
const { created, open } = await db.transaction(async tx => {
  const created = await tx.queryWithColumns(
    'INSERT INTO orders (customer_id, total) SELECT id, 0 FROM customers RETURNING id, customer_id',
    [],
    { maxRows: 100 },
  )
  const open = await tx.queryWithColumns('SELECT id, total FROM orders WHERE total = 0', [], {
    maxBytes: 1024 * 1024,
  })
  return { created, open }
})
```

A limit leaves rows out of the answer, but the write still makes every change, so the `INSERT` above creates an order for every customer even when `created` holds only 100 rows. SQLite keeps every row of a `RETURNING` clause in memory until the statement finishes, so a limit bounds the rows that Sirannon copies into the answer, while SQLite's copy stays the size of the whole result. The time limit of the `transaction` call covers each read in the callback, so `tx.queryWithColumns` takes no `executionTimeoutMs` or read concern. Inside a replicated `transaction` callback, `tx.query` and `tx.queryWithColumns` refuse a schema change with `REPLICATION_ERROR`, because only `tx.execute` records a schema change for the replicas.

## Execution time limits

Without a limit, SQLite keeps a statement's connection busy until it finishes the statement, while every caller that needs that connection waits. Set `executionTimeoutMs` on a call to cap how long it can execute. Once the limit passes, SQLite stops the statement that is executing, after which Sirannon rolls back the call's transaction and fails the call with an `ExecutionTimeoutError` whose code is `EXECUTION_TIMEOUT`. Because the call writes nothing, you can retry it. Set the limit to a whole number of milliseconds from 1 to 2147483647, because Sirannon refuses any other value with `INVALID_EXECUTION_TIMEOUT` before it executes a statement.

```ts
const sirannon = new Sirannon({ driver: betterSqlite3({ executionTimeouts: true }) })
const db = await sirannon.open('reports', './reports.db')

const totals = await db.query('SELECT region, sum(total) AS total FROM orders GROUP BY region', [], {
  executionTimeoutMs: 2000,
})

await db.transaction(
  async tx => {
    await tx.execute('UPDATE accounts SET balance = balance - ? WHERE id = ?', [25, 'acct-1'])
    await tx.execute('UPDATE accounts SET balance = balance + ? WHERE id = ?', [25, 'acct-2'])
  },
  { executionTimeoutMs: 500 },
)
```

You can pass the option to `query`, `queryOne`, `queryWithColumns`, `execute`, `executeBatch`, `executeTransaction`, `transaction`, and `bulkLoad`. Sirannon measures the limit from the moment that the call starts to execute on its connection, and in a transaction the one limit applies to every statement as well as to the time that your callback spends between them. Sirannon checks the time left before each statement and again before `COMMIT`, but it never stops a `COMMIT`, so a call that fails with `EXECUTION_TIMEOUT` commits nothing. After one statement of a transaction times out, Sirannon refuses every later statement of that transaction with `EXECUTION_TIMEOUT` and rolls the transaction back, even when your callback catches the error and returns.

Inside a `transaction` callback that has a limit, Sirannon stops a read or a write that you make through `db` at the callback's deadline too. A write through `db` joins the callback's transaction, so when that write times out, Sirannon rolls back the whole transaction, including the writes that the callback made through `tx` before it.

Sirannon commits each write that has a limit in a separate transaction, outside group commit, because SQLite rolls back the whole transaction when it stops a write, so a timeout inside a shared commit can undo the writes of other callers. With `writerWorker` on, the worker thread applies the call's limit to each statement that it executes for the call.

Only the better-sqlite3 driver can stop a statement at a time limit. Install `@delali/sirannon-sqlite`, the package that row counts need, and create the driver with `betterSqlite3({ executionTimeouts: true })`. Before each call that has a limit, that package's build of better-sqlite3 arms a timer on a watchdog thread that the whole process shares, and it disarms the timer as the call returns, so the watchdog never interrupts a later statement on the same connection. The driver fails `open` with `EXECUTION_TIMEOUT_UNSUPPORTED` when `@delali/sirannon-sqlite` is missing or has no build for your platform. The other drivers report no `executionTimeouts` capability, so Sirannon refuses a call that sets a limit on them with `EXECUTION_TIMEOUT_UNSUPPORTED` before it executes a statement.

## Live queries

`db.live` returns a query result that Sirannon updates from change events, so a view re-renders without polling or re-reading the table:

```ts
const orders = await db.live<{ id: number; total: number }>(
  'SELECT id, total FROM orders WHERE status = ? ORDER BY id',
  ['pending'],
)

orders.subscribe(() => render(orders.getState()))
```

The update kinds, the three cases that trigger a second read, and the statements that a live query can maintain are in the [live queries guide](live-queries.md).

## Migrations

Sirannon applies each numbered migration file once inside a transaction and records it in `_sirannon_migrations` with a checksum. Versions must be integers from 1 to 2,147,483,647 so that they fit `PRAGMA user_version`, which Sirannon sets to the highest applied version.

Because Sirannon opens and commits the transaction, a pending migration's SQL can't contain `BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT`, or `RELEASE`, and it can't create or drop a temporary table, view, index, or trigger, since that object remains on the writer connection after the migration. Sirannon checks every pending migration before it applies the first one and fails with `FORBIDDEN_SQL` when one breaks either rule, so none of them applies. To rebuild a table, copy its rows into a regular table and drop that table before the migration ends. A migration that is already applied is exempt, so a database whose history contains one opens and migrates as before.

```txt
migrations/
  001_create_users.up.sql
  001_create_users.down.sql
  002_add_email_index.up.sql
```

```ts
import { loadMigrations } from '@delali/sirannon-db/file-migrations'

const migrations = loadMigrations('./migrations')
await db.migrate(migrations)

await db.rollback(migrations)      // undo the last migration
await db.rollback(migrations, 2)   // undo everything after version 2
await db.rollback(migrations, 0)   // undo everything
```

Pass migration objects directly when your migrations are not in files:

```ts
await db.migrate([
  { version: 1, name: 'create_users', up: 'CREATE TABLE users (id INTEGER PRIMARY KEY)', down: 'DROP TABLE users' },
])
```

Changing a column's type, or placing a new column between others, means copying the table into a new one. SQLite ignores `PRAGMA foreign_keys` inside a transaction, so with foreign keys on, dropping the old table can delete or clear every row that refers to it. Put `PRAGMA foreign_keys = OFF` anywhere among the statements of such a migration, as SQLite's documented procedure for that change does. Sirannon then turns foreign keys off before the migration's transaction, checks every foreign key with `PRAGMA foreign_key_check` before it commits, and turns them back on afterwards. When a row refers to a parent row that the copy lost, the migration rolls back with `MIGRATION_ERROR`, and the error message contains the first of those rows:

```sql
PRAGMA foreign_keys = OFF;
CREATE TABLE new_customers (id INTEGER PRIMARY KEY, name TEXT NOT NULL, score INTEGER);
INSERT INTO new_customers SELECT id, name, CAST(score AS INTEGER) FROM customers;
DROP TABLE customers;
ALTER TABLE new_customers RENAME TO customers;
```

A function migration does the same with `withoutForeignKeys: true`. If you set that flag on a string migration, include `PRAGMA foreign_keys = OFF` in its `up` SQL, because a device receives only the SQL. Sirannon rejects a string migration that sets the flag without the pragma with `MIGRATION_VALIDATION_ERROR`. A `PRAGMA foreign_keys = ON` inside the migration has no effect, because SQLite applies it only outside a transaction.

A bundler such as Vite can inline `.sql` files as strings, so a bundled app can build the same set without filesystem access:

```ts
import { migrationsFromFiles } from '@delali/sirannon-db'

const files = import.meta.glob('./migrations/*.sql', { query: '?raw', import: 'default', eager: true })
await db.migrate(migrationsFromFiles(files))
```

A baseline replaces a long migration history with one file. Write one file that contains the full schema, and mark the highest version that it replaces. Sirannon applies the baseline and every later migration to a fresh database, while a database that already has a history goes on using that history:

```ts
const migrations = loadMigrations('./migrations', { baseline: { version: 701, through: 700 } })
```

Declare the set on the registry to migrate every database that it opens, including a tenant database that it resolves on first use:

```ts
import { createTenantResolver, Sirannon } from '@delali/sirannon-db'
import { loadMigrations } from '@delali/sirannon-db/file-migrations'

const sirannon = new Sirannon({
  driver,
  migrations: () => loadMigrations('./migrations'),
  lifecycle: {
    autoOpen: { resolver: createTenantResolver({ basePath: '/data/tenants' }) },
  },
})

const db = await sirannon.resolve('tenant-42')
```

## Row expiry

Sirannon can delete each row of a table once the time in the row's expiry column has passed, which removes old sessions, one-time codes, and cached answers without a scheduled job in your application. Declare the rule in a migration, and give the table an index whose first column is the expiry column and which has no `WHERE` clause:

```sql
CREATE TABLE sessions (id TEXT PRIMARY KEY, user_id TEXT NOT NULL, expires_at INTEGER);
CREATE INDEX sessions_expires_at ON sessions (expires_at);
PRAGMA sirannon_expire_rows = 'sessions(expires_at, seconds)';
```

The unit is `seconds` or `milliseconds`, and the column contains a Unix time in that unit. Sirannon deletes only the rows whose expiry value is an integer or a real number, so store NULL in a row that you want to keep. `PRAGMA sirannon_keep_rows = 'sessions'` removes the rule, so put that statement in the down SQL of the migration that declares the rule.

Pass `rowExpiry()` from `@delali/sirannon-db/row-expiry` to the registry, so that Sirannon deletes the expired rows in the background. The code that deletes them is only in that entry point, so your bundler leaves it out of any bundle that never imports it:

```ts
import { Sirannon } from '@delali/sirannon-db'
import { rowExpiry } from '@delali/sirannon-db/row-expiry'

const sirannon = new Sirannon({ driver, migrations, rowExpiry: rowExpiry() })
```

Sirannon stores the rule in the database file and starts a sweep when it opens the database. After each sweep, it schedules the next one for the earliest expiry time that remains, at most 60 seconds ahead, so a query that must never return an expired row has to filter on the expiry column as well. On each sweep, Sirannon deletes up to 1,000 rows from one table in a single write transaction before it moves to the next table with a rule, until every one of those tables is free of expired rows.

When you rename the table or its expiry column, Sirannon moves the rule to the new name. When you drop the table, Sirannon deletes its rule as well, unless the same migration puts another table with the expiry column under the original name. Sirannon refuses, with `EXPIRY_RULE_ERROR`, a statement that drops the last index that a rule can use. When the registry has no `rowExpiry`, Sirannon refuses, with `ROW_EXPIRY_NOT_LOADED`, to open a writable database that contains a rule, because only a process with `rowExpiry` deletes expired rows.

SQLite ignores an unrecognised pragma and reports no error, so a misspelt `sirannon_expire_row` can leave a table without its rule. Sirannon therefore refuses a pending migration with `MIGRATION_VALIDATION_ERROR` when one of its pragmas is neither a Sirannon pragma nor one that SQLite's `pragma_list` reports. `query` and `execute` refuse a Sirannon pragma with `FORBIDDEN_SQL`, so you can change a rule only through a migration.

In a replication group, only the primary deletes expired rows, while each replica applies those deletes as replicated changes. Pass `rowExpiry()` on every node, because any replica can become the primary. The feature level that a group needs is in the [replication guide](replication.md#host-many-databases-on-one-node). Leave `rowExpiry` out of a device's registry, so that a device applies both pragmas without storing a rule and receives the server's deletes when it syncs.

## Backups

`backup()` copies a database to a file while it stays open for reads and writes, because SQLite copies the pages in steps and a write can commit in the gap between two of them:

```ts
await db.backup('./backups/snapshot.db')
```

The cron schedule, sending a copy to storage that you supply, the chain of changes that follows each full copy, and restoring from a moment that you name are in the [backups guide](backups.md).

## Hooks and metrics

A before-hook refuses the operation by throwing. Sirannon calls an after-query hook whether the statement succeeds or fails, and when it fails, `ctx.error` contains the error that the caller receives.

```ts
sirannon.onBeforeQuery(ctx => {
  if (!isAllowedStatement(ctx.sql)) throw new Error('Statement not allowed')
})

sirannon.onAfterQuery(ctx => console.log(`[${ctx.databaseId}] ${ctx.sql} took ${ctx.durationMs}ms`))

const withMetrics = new Sirannon({
  driver,
  metrics: {
    onQueryComplete: m => histogram.observe(m.durationMs),
    onConnectionOpen: m => gauge.inc({ db: m.databaseId }),
    onCDCEvent: m => counter.inc({ table: m.table, op: m.operation }),
    onChangeLogFailure: m => console.error(`The change log of ${m.databaseId} grows`, m.error),
  },
})
```

The registry has five methods that register a global hook: `onBeforeQuery`, `onAfterQuery`, `onBeforeConnect`, `onDatabaseOpen`, and `onDatabaseClose`. Register `onBeforeSubscribe`, `onBeforeSnapshot`, and `onBeforePush` through the `hooks` constructor option. The server calls the first once for each table that a client subscribes to, the second once for each table that a snapshot reads, and the third once for each table that a pushed device batch writes to. Each of them receives the identity that the `authenticate` hook returns for the request, and a hook refuses the request by throwing. A substring match on SQL misses a statement that someone rewrites to avoid it, so pair hooks with an allow-list of known statements.

### Rows read and rows written

When you host many tenants on one machine, you can bill each tenant by the rows that SQLite reads and writes for its statements, because those counts stay the same however busy the machine is. Install `@delali/sirannon-sqlite` in the same project as `@delali/sirannon-db`, and pass `rowCounts: true` to the better-sqlite3 driver:

```bash
pnpm add -E @delali/sirannon-sqlite
```

```ts
import { betterSqlite3 } from '@delali/sirannon-db/driver/better-sqlite3'

const usage = new Map<string, { rowsRead: number; rowsWritten: number }>()

const metered = new Sirannon({
  driver: betterSqlite3({ rowCounts: true }),
  metrics: {
    onQueryComplete: ({ databaseId, rowsRead = 0, rowsWritten = 0 }) => {
      const tenant = usage.get(databaseId) ?? { rowsRead: 0, rowsWritten: 0 }
      tenant.rowsRead += rowsRead
      tenant.rowsWritten += rowsWritten
      usage.set(databaseId, tenant)
    },
  },
})
```

Sirannon then sets `rowsRead` and `rowsWritten` on every statement that it reports to `onQueryComplete`, including each statement inside a transaction and each statement that fails. For a failed statement, Sirannon reports the rows that SQLite read before the failure, so a tenant pays for a scan that ends in an error. When a write fails with `WRITER_WORKER_TIMEOUT`, SQLite can finish it after the deadline, so Sirannon delays that statement's report until the writer worker answers and then reports the rows that SQLite read and wrote, with `error: true`. A tenant therefore pays for a write that it slows past the deadline on purpose. Sirannon leaves both counts out only when the writer worker exits, crashes, or closes before it answers, because Sirannon cannot then tell how much of the statement SQLite executed. Sirannon reports 5,000 rows read for a scan of 5,000 rows that returns five of them, and one row read for a lookup by primary key. Each row that a write inserts, updates, or deletes counts as one row written, and so does each index entry that the write inserts. Both counts include the work of every trigger that the statement fires, including foreign-key actions. Each count is exact up to 2^53 - 1 rows for one statement, which is the largest integer that a JavaScript number can represent exactly.

Sirannon's build of SQLite leaves the work of the change-capture triggers that Sirannon installs out of both counts. However, SQLite takes a second pass over the changed rows of some statements on any table that has a trigger, so those statements on a watched table read more rows than they read on the same table without change capture. A multi-row `UPDATE` reads each updated row once or twice more, and a `DELETE` that can remove more than one row reads each deleted row once more. A `DELETE` with no `WHERE` clause reads each row twice, while on a table without triggers it reads none, because SQLite then empties the table without visiting its rows. An `INSERT ... SELECT` reads each inserted row once more, because SQLite first copies the selected rows into a temporary table. Rows written stay the same, and so do the rows read by a statement that changes one row through its primary key.

Sirannon also reports each read that a live query makes to `onQueryComplete` with `source: 'live'`, whether the live query reads its first rows, reads a second time, or checks the rows that a transaction changed. It reports no counts for change delivery, device sync, backups, or the changes that one node applies from another. With [replication](replication.md), the primary reports every write that it executes, including each write that a replica forwards to it, and each replica reports the reads that it serves. The server keeps both counts out of every response that it sends to a client, so only your `onQueryComplete` callback receives them.

With `rowCounts: true`, the driver opens every database through `@delali/sirannon-sqlite`. When you install that package, npm also installs the build for your platform, which is better-sqlite3 compiled against Sirannon's build of SQLite. `open` throws `ROW_COUNTS_UNSUPPORTED` when the package or your platform's build is missing, so a metered host executes only the statements that it can bill. On a platform without a published build, compile one with `native/sqlite/build.mjs` from the Sirannon repository and pass its path as `sqliteBindingPath`. The other drivers count no rows, so Sirannon leaves both fields out of their metrics. Your callback can therefore tell a statement that read no rows, where `rowsRead` is 0, from a statement that no driver counted, where `rowsRead` is absent.

## Multi-tenant lifecycle

```ts
import { createTenantResolver, Sirannon } from '@delali/sirannon-db'

const sirannon = new Sirannon({
  driver,
  lifecycle: {
    autoOpen: { resolver: createTenantResolver({ basePath: '/data/tenants' }) },
    idleTimeout: 300_000,
    maxOpen: 50,
  },
})

const db = await sirannon.resolve('tenant-42')
```

`createTenantResolver` accepts lowercase letters, digits, underscores, and hyphens, with a letter or digit first. It appends `.db` to an accepted identifier. The resolver returns `undefined` for a path separator, a capital letter, or a file name over 255 characters.

An HTTP route returns `400 INVALID_REQUEST` before the resolver runs when the decoded identifier starts with a slash, a backslash, or a drive letter, or when it contains a `.` or `..` path segment. When a request reaches the resolver and the resolver returns `undefined`, the server returns `404 DATABASE_NOT_FOUND`. A client must handle both responses.

`Sirannon.resolve` returns an already-open database before it consults the resolver, so the resolver's path rule applies only to a database that it opens. Register an already-open database under an identifier only when callers may reach that file. Sirannon blocks path traversal through the identifier, but the filesystem can follow a symbolic link under `basePath`. Give write access to the tenant directory only to the application account. Keep every tenant database as a regular file under `basePath`.

The option tables for every constructor above are in the [configuration reference](configuration.md).
