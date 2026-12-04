# Replicated writes

A commit wakes the sender. The sender also checks for missed changes and expired acknowledgements every `batchIntervalMs`. Concurrent inserts, updates, deletes, and replacements can share a disk flush. Each caller waits for its requested write concern. A write with an execution time limit commits separately on the primary.

To keep reads responsive during a disk flush, open the database with `writerWorker: true` and pass the database and replication settings to `new ReplicationEngine(db, config)`. The engine then uses the database's writer worker. Use `await db.watch('orders')` to capture changes to the orders table.

To share writer threads across databases, set `writerPoolSize` on the `Sirannon` registry. With this setting, `new ReplicationEngine(db, config)` uses the pool unless you disable `writerWorker`. If you pass a writer as the second constructor argument, the engine uses that connection.

## Write concerns

In static mode, a write without `writeConcern` returns after the local commit, while in coordinator mode it waits for `'majority'`. In coordinator mode, the engine counts the configured voting nodes towards `'majority'`, including the durable commit on the primary, so a majority write is still present after an automatic failover that loses only the primary.

Pass a write concern to `engine.execute` in `primary.ts` from the [primary setup guide](replication.md#start-the-primary) to set how many replicas must acknowledge the write. A majority write on a primary with no connected replica fails with `WRITE_CONCERN_ERROR` once `timeoutMs` passes, so wait until a replica connects before you send one:

```ts
while (!engine.status().peers.some(peer => peer.connected)) {
  await new Promise(resolve => setTimeout(resolve, 500))
}

await engine.execute('INSERT INTO orders (id, total) VALUES (?, ?)', [1, 4999], {
  writeConcern: { level: 'majority', timeoutMs: 5000 },
})
```
