# A migration pragma declares row expiry, and only the primary deletes

Many applications store rows that are useful only until a set time, such as sessions, cached responses, rate-limit counters, and agent memory. SQLite has no way to delete those rows automatically, so each application has to schedule the deletes itself. By contrast, MongoDB, CockroachDB, and Redis delete expired data automatically. Turso lists row expiry as an open feature idea in its backlog, while Cloudflare's Durable Objects documentation includes an example in which an application builds expiry with an alarm. Sirannon will therefore support row expiry, declared in a migration with `PRAGMA sirannon_expire_rows`. Sirannon will store each rule in the database so that every copy of a replication group holds the same rules. Only the primary will delete expired rows, which replicas then receive through replication. The maintainer will write the normative rules into `packages/spec/`.

## Why this over the alternatives

- **Sirannon can read the rule from code when the database opens.** Every node will then need the same setting in its configuration, so a new primary that opens without that setting will stop deleting expired rows without reporting an error. By contrast, MongoDB defines expiry as an option on an index, while CockroachDB defines it as a storage parameter of the table, so in both databases the rule is part of the schema.
- **Sirannon can take the rule from a function migration.** A function migration has no checksum, so the server sends it to devices without SQL. Every device will then have to resync from a snapshot, as `packages/spec/08-device-sync.md` states.
- **Sirannon can take the rule from `SELECT sirannon_expire_rows(...)` in the migration SQL**, which is how cr-sqlite marks a table with `SELECT crsql_as_crr(...)`. Every Sirannon release from before this feature will pass that statement to SQLite, which rejects it with `no such function`. Every device on an older app version will then stop syncing until its user updates the app.
- **Sirannon can delete an expired row when a read reaches it**, an idea that Turso contributors discussed in issue 3273. A read will then have to write, but replicas and read-only connections can only read. Rows that no query reaches will also remain in the table indefinitely.

## Decision

- A migration will declare a rule with `PRAGMA sirannon_expire_rows = 'sessions(expires_at, milliseconds)'`, and a later migration will remove it with `PRAGMA sirannon_keep_rows = 'sessions'`. SQLite ignores any pragma name outside its built-in list, so an older Sirannon release, a device on an older app version, and any other SQLite tool can apply the migration without an error. Sirannon detects `PRAGMA foreign_keys = OFF` in migration SQL today, and it will detect the expiry pragmas in the same way.
- Each rule will include the unit of the expiry column, which is either seconds or milliseconds since the Unix epoch. SQLite has no timestamp type, so Sirannon cannot read the unit from the column. If Sirannon reads seconds as milliseconds, it will treat every row as expired and can delete the whole table. Sirannon will keep every row whose expiry value is NULL or is not a number.
- Sirannon will accept the migration only when the table and the column exist and an index starts with the expiry column.
- Sirannon will refuse a pragma in a migration unless it is a Sirannon pragma or appears in SQLite's `pragma_list`, because SQLite accepts a misspelt pragma without an error. On a SQLite build that lacks `pragma_list`, a migration will be able to hold only `PRAGMA foreign_keys` and Sirannon pragmas, which matches what Sirannon accepts in a replicated migration today. Sirannon will exempt every migration that a database applied before this check existed.
- In tests on 11 December 2026, `pragma_list` returned the full set of pragmas on node:sqlite, better-sqlite3, the encrypting better-sqlite3 build, wa-sqlite, and Bun on Linux. Expo builds SQLite for iOS and Android without `SQLITE_OMIT_INTROSPECTION_PRAGMAS`, so those builds include `pragma_list`.
- When an application passes a migration set to `migrate`, Sirannon will check that the database holds the rule of every applied migration that declares one, and it will fail if a rule is missing. An older Sirannon release passes the pragma to SQLite, which ignores it, so a database that such a release migrated can lack the rule even though its history lists the migration as applied.
- The primary will send each rule to replicas as a separate change behind a new feature level, in the way that it sends migration history from feature level 4. The separate change is necessary because a replica receives a migration's schema and row changes and never executes the migration itself. A first sync will send the rules together with the copied tables.
- An application will opt in by passing `rowExpiry()` from `@delali/sirannon-db/row-expiry` to the `Sirannon` constructor. Outside a device, Sirannon will refuse to open a database that holds a rule when the process omitted `rowExpiry()`.
- Only a primary, or a database outside any replication group, will delete expired rows. It will delete them in batches, each in a separate transaction under the write gate and the writer lock. A sweep will take one batch from each rule's table in turn until every table is free of expired rows, as MongoDB moves to its next TTL index after 50,000 documents or one second and then starts a new pass over the indexes. Replicas, change subscribers, and devices will receive these deletes as ordinary deletes. In coordinator mode, the primary will wait until every copy in the in-sync set holds a batch before it writes the next one, because a primary removes a replica from the in-sync set when the replica falls more than `coordinator.maxReplicaLagMs` behind.
- On a device, expired rows will remain until device sync delivers the server's deletes, because an offline device holds only the expiry time that it last synced. If the server extends a row while the device is offline, a delete from the device can remove that live row from the server. A device's registry omits `rowExpiry()`, and a registry without it applies both pragmas without storing a rule, so a device can apply the migration set that it shares with the server.
- The maintainer will decide in the spec how renaming or dropping the table, the expiry column, or its index changes the rule.

## Cost

- An expired row will remain readable until a sweep deletes it, which under load can take more than one pass. Applications that need an exact cut-off will therefore have to filter on the expiry column, which is the advice that CockroachDB gives its users.
- Sirannon will compare the expiry column with the primary's wall clock, so a primary with a fast clock will delete rows early.
- Each expired row will add a delete to the change log for replicas, devices, and subscribers to receive. A rule added to a table full of expired rows will therefore produce a burst of deletes.
- After someone restores an old backup, the next sweep will delete every row whose expiry time passed since that backup.
- If an older Sirannon release applied the migration, the database will lack the rule. A newer release will detect the missing rule only when the application calls `migrate` with the migration set.

## References

- MongoDB TTL indexes: <https://www.mongodb.com/docs/manual/core/index-ttl/>
- CockroachDB row-level TTL: <https://www.cockroachlabs.com/docs/stable/row-level-ttl>
- Redis key expiry: <https://redis.io/docs/latest/commands/expire/>
- Cloudflare Durable Object TTL example: <https://developers.cloudflare.com/durable-objects/examples/durable-object-ttl/>
- Turso issue 3273, support for TTL: <https://github.com/tursodatabase/turso/issues/3273>
- cr-sqlite: <https://github.com/vlcn-io/cr-sqlite>
- SQLite pragmas, including how SQLite treats an unknown pragma: <https://www.sqlite.org/pragma.html>
