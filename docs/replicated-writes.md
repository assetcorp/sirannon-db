# Replicated writes

A commit wakes the sender. While a hosted group has changes to send or acknowledgements to collect, the sender checks its progress every `batchIntervalMs`. Concurrent inserts, updates, deletes, and replacements can share a disk flush. Each caller waits for its requested write concern. A write with an execution time limit commits separately on the primary.

To keep reads responsive during a disk flush, open the database with `writerWorker: true` and pass the database and replication settings to `new ReplicationEngine(db, config)`. The engine then uses the database's writer worker. Use `await db.watch('orders')` to capture changes to the orders table.

To share writer threads across databases, set `writerPoolSize` on the `Sirannon` registry. With this setting, `new ReplicationEngine(db, config)` uses the pool unless you disable `writerWorker`. If you pass a writer as the second constructor argument, the engine uses that connection.

## Open replicated databases on demand

Use a `ReplicationPool` on each [replication node](replication.md#host-many-databases-on-one-node) to limit how many groups the node keeps open. Give each voter a catalogue that maps group IDs to local file paths, database options, and replication settings. Look up the ID in the catalogue so that a caller or a peer can only open a registered file.

```ts
import { ReplicationPool, type PooledGroup } from '@delali/sirannon-db/replication'

const catalogue = new Map<string, PooledGroup>([
  ['shop', {
    path: './data/shop.db',
    replication: { role: 'primary', votingDataBearingNodeIds: nodeIds },
  }],
])
const pool = new ReplicationPool({
  node,
  registry: sirannon,
  maxOpen: 512,
  maxRecovering: 24,
  idleTimeoutMs: 5000,
  resolve: id => catalogue.get(id),
})
await pool.start()
```

Set `role: 'replica'` on the other voters. Give the pool exclusive access to each file. The resolver can look up the registration asynchronously. Let the pool attach each group when a caller or a peer needs it.

Send the first request to the configured primary. Once the group exists, use `pool.groupState(id)?.currentPrimary?.nodeId` to route requests even when the file is closed. Check `engine.status().health.canWrite` before you write because the primary can change after the lookup.

Pass `databasePool: pool` to the server that uses the same registry. The server keeps the database open while it handles a statement or sync request. A WebSocket holds its place until it closes and its last request finishes. For background work, use `pool.withDatabase` and await all database operations inside the callback.

By default, the pool recovers a group on demand after a restart. Set `maxRecovering` on each voter to let it catch up in the background. In this example, recovery can use up to 24 of the 512 places in the pool.

The pool counts groups that it opens or closes towards `maxOpen`. When the pool is full, it can close an idle group before `idleTimeoutMs` elapses to make room for another registered group. It closes the least recently used group that it can safely release.

The primary waits for every other member to acknowledge its latest write. A replica waits for its connection to the primary to close. Each voter needs a live lease and must finish any pending backup capture. Groups with row expiry stay open so that the primary can delete expired rows. If the pool cannot safely close any group, the request fails with `WRITE_OVERLOADED`.

A group can also keep its whole database in object storage, in which case each voter needs disk only for the pages in use. The [object storage guide](object-storage.md#replication-groups) shows how to set the store for a group.

Close the server and finish any background work before you call `await pool.stop()`. Then close the node and the registry.

## Measure when writes resume after a crash

Measure the time from the crash until each affected database confirms a majority write. A replacement primary can answer a read while the other voter checks which transactions the two copies share. On a three-voter cluster with one voter down, both survivors must hold the write before the primary can confirm it.

The node session and the controller lease each default to ten seconds. To test shorter leases, give every `ReplicationNode` the same settings. The hosted failover test requests `sessionTtlMs: 3000` and `controller: { leaseTtlMs: 2000, tickIntervalMs: 100 }`. Check the lease lengths that etcd grants. Check that the nodes can renew both leases under peak load. If a busy node misses a renewal deadline, the controller can replace it while the process is alive.

The test shares eight writer threads across databases on each voter. Each node allows 24 concurrent syncs and eight concurrent backups. Each group allows five seconds of replica lag. Keep backups on during the test so that the measurements include the disk writes that backups need.

Test a crash that takes out the controller as well as one that leaves it in place. If the new controller hasn't seen the former primary's live session since it took the lease, it must wait a full session period before it can promote a replica. The write timeout limits how long the primary waits for acknowledgements. It sets no deadline for a new primary to take over.

## Write concerns

In static mode, a write without `writeConcern` returns after the local commit, while in coordinator mode it waits for `'majority'`. In coordinator mode, the engine counts the configured voting nodes towards `'majority'`, including the durable commit on the primary, so a majority write survives an automatic failover that loses only the primary.

Pass a write concern to `engine.execute` in `primary.ts` from the [primary setup guide](replication.md#start-the-primary) to set how many replicas must acknowledge the write. A majority write on a primary with no connected replica fails with `WRITE_CONCERN_ERROR` once `timeoutMs` passes, so wait until a replica connects before you send one:

```ts
while (!engine.status().peers.some(peer => peer.connected)) {
  await new Promise(resolve => setTimeout(resolve, 500))
}

await engine.execute('INSERT INTO orders (id, total) VALUES (?, ?)', [1, 4999], {
  writeConcern: { level: 'majority', timeoutMs: 5000 },
})
```

## Retry a write after a timeout

A primary can commit a write before it reports `WRITE_CONCERN_ERROR`. To retry safely, use `executeOnce` on the coordinated primary from the first call. Apply `WRITE_RECEIPTS_SCHEMA` once as a migration in each database. Keep change capture on for the application table and `write_receipts`, and allow only trusted code to change receipts.

```ts
import { executeOnce } from '@delali/sirannon-db/replication'

await pool.withDatabase('shop', async engine => {
  if (!engine.status().health.canWrite) throw new Error('The primary is unavailable')
  return executeOnce(engine, {
    scope: authenticatedAccountId,
    requestId: adjustmentId,
    sql: 'UPDATE orders SET total = total + ? WHERE id = ?',
    params: [500, 1],
  }, { writeConcern: { level: 'all', timeoutMs: 5000 } })
})
```

Give each write a unique ID within the caller's scope. After a lost reply, retry with the same scope, ID, SQL, and parameter values and types. The primary confirms the receipt again and returns the original result. If you reuse the ID for a different write in that scope, the primary returns `INVALID_REQUEST`. Keep each receipt for as long as a caller can retry because deleting it allows the write to execute again.
