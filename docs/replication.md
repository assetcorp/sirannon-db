# Distributed replication

<p align="center">
  <img src="assets/replication-topology.svg" alt="Diagram of Sirannon's coordinator-backed replication. Clients write to the current primary and read from eligible nodes. The primary replicates to the replicas over gRPC with mutual TLS. A Sirannon controller performs failover through leases and atomic term updates in etcd." width="820">
</p>

One primary accepts writes and pushes its changes to read replicas, which serve reads and forward writes to the primary when `writeForwarding` is on. Each node opens a separate SQLite file, so Sirannon moves checksummed batches of changes between the nodes over a replication transport.

In this guide, you'll build `primary.ts` and `replica.ts`, and then `node-a.ts` for coordinator mode. Each file is a complete program.

## Install the transport

Install the core package, a driver, and the three packages that the gRPC transport imports:

```bash
pnpm add -E @delali/sirannon-db better-sqlite3 @grpc/grpc-js @bufbuild/protobuf grpc-health-check
```

When the process cannot load one of those three packages, `engine.start()` fails with code `TRANSPORT_DEPENDENCY_MISSING` and a message that contains the name of the package.

## Create the certificates

The nodes authenticate each other over mutual TLS, so each node needs a key, a certificate, and the certificate of the authority that signed every node certificate. Set each certificate's common name to the node's `nodeId`, because a node closes the stream from a peer whose certificate common name differs from the `nodeId` in that peer's handshake. The subject alternative name must match the host name that the other node dials.

```bash
mkdir -p certs data

openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=Orders replication CA" \
  -keyout certs/ca.key -out certs/ca.crt

for entry in primary:primary-us-east-1:primary.example.com replica:replica-eu-west-1:replica.example.com; do
  IFS=: read -r file node host <<< "$entry"
  printf 'basicConstraints = CA:FALSE\nkeyUsage = digitalSignature, keyEncipherment\nextendedKeyUsage = serverAuth, clientAuth\nsubjectAltName = DNS:%s\n' "$host" > "certs/$file.ext"
  openssl req -newkey rsa:2048 -nodes -subj "/CN=$node" -keyout "certs/$file.key" -out "certs/$file.csr"
  openssl x509 -req -in "certs/$file.csr" -days 825 -CA certs/ca.crt -CAkey certs/ca.key -CAcreateserial \
    -extfile "certs/$file.ext" -out "certs/$file.crt"
done
```

Replace both host names with the ones that your nodes use.

## Start the primary

Open a writer connection, create the tables that you replicate, and watch each of them with a `ChangeTracker`, because the tracker records changes only on a table that you watch. Then open the same file through a `Sirannon` registry, and start a `ReplicationEngine` in the primary role:

```ts
import { ChangeTracker, Sirannon } from '@delali/sirannon-db'
import { betterSqlite3 } from '@delali/sirannon-db/driver/better-sqlite3'
import { PrimaryReplicaTopology, ReplicationEngine } from '@delali/sirannon-db/replication'
import { GrpcReplicationTransport } from '@delali/sirannon-db/transport/grpc'

const dbPath = './data/orders.db'
const driver = betterSqlite3()

const writerConn = await driver.open(dbPath)
await writerConn.exec('CREATE TABLE IF NOT EXISTS orders (id INTEGER PRIMARY KEY, total INTEGER NOT NULL)')

const tracker = new ChangeTracker()
await tracker.watch(writerConn, 'orders')

const sirannon = new Sirannon({ driver })
const db = await sirannon.open('orders', dbPath)

const transport = new GrpcReplicationTransport({
  host: '0.0.0.0',
  port: 4200,
  tlsCert: './certs/primary.crt',
  tlsKey: './certs/primary.key',
  tlsCaCert: './certs/ca.crt',
})

const engine = new ReplicationEngine(db, writerConn, {
  nodeId: 'primary-us-east-1',
  topology: new PrimaryReplicaTopology('primary'),
  transport,
  snapshotConnectionFactory: () => driver.open(dbPath, { readonly: true }),
  changeTracker: tracker,
})

await engine.start()
```

The engine records and applies changes through the writer connection. `snapshotConnectionFactory` opens a read-only connection, so a joining node can copy a consistent snapshot while the primary keeps accepting writes.

For group commits and reads during a disk flush, see [Replicated writes](replicated-writes.md).

## Point a replica at the primary

The replica opens a separate file and dials the primary at the address in `transportConfig.endpoints`. In static mode, a replica opens no listening port, so its transport takes only the certificate paths. During first sync, the replica calls `watch` on each table that it copies, so `replica.ts` needs no `watch` call:

```ts
import { ChangeTracker, Sirannon } from '@delali/sirannon-db'
import { betterSqlite3 } from '@delali/sirannon-db/driver/better-sqlite3'
import { PrimaryReplicaTopology, ReplicationEngine } from '@delali/sirannon-db/replication'
import { GrpcReplicationTransport } from '@delali/sirannon-db/transport/grpc'

const dbPath = './data/orders-replica.db'
const driver = betterSqlite3()

const writerConn = await driver.open(dbPath)
const tracker = new ChangeTracker()

const sirannon = new Sirannon({ driver })
const db = await sirannon.open('orders', dbPath)

const transport = new GrpcReplicationTransport({
  tlsCert: './certs/replica.crt',
  tlsKey: './certs/replica.key',
  tlsCaCert: './certs/ca.crt',
})

const engine = new ReplicationEngine(db, writerConn, {
  nodeId: 'replica-eu-west-1',
  topology: new PrimaryReplicaTopology('replica'),
  transport,
  transportConfig: { endpoints: ['primary.example.com:4200'] },
  writeForwarding: true,
  changeTracker: tracker,
})

await engine.start()
```

With `writeForwarding: true`, when you send a write to the replica's `engine.execute`, the replica forwards it to the primary, which then replicates it back. The replica sends your write concern with the write, and the primary waits for it, or for its default when you state none, before it replies. When the primary raises an error, such as `WRITE_CONCERN_ERROR` or `STALE_PRIMARY`, the replica raises it to you with its code unchanged.

`engine.executeTransaction` forwards a fixed list of statements in the same way, and the primary executes them in one transaction. `engine.transaction` takes a callback, so it executes only on a node that accepts writes. On the node that executes a statement, Sirannon calls the query hooks and the `onQueryComplete` callback of the registry that opened `db`. A forwarded write therefore reaches the primary's hooks and metrics, while a replica reports only the reads that it serves. To bill rows read and written, open `writerConn` through the same driver as the registry, created with `rowCounts: true`, because Sirannon reports neither count for a write on a connection that counts no rows.

With `initialSync` on, which is the default, a new node copies the whole database before it serves reads. The source streams the schema and the table data in checksummed batches, and then it sends a manifest. The joining node passes through the phases `pending`, `syncing`, `catching-up`, and `ready`, and `engine.status().syncState.phase` gives the current one. For a database that is too large to copy over the network, copy the file yourself, and then start the replica with `initialSync: false` and with `resumeFromSeq` set to the sequence that your copy reached. Connect that replica within the primary's `cdcRetention` window, because the primary holds no change for a replica that has never connected. When the primary has already deleted a change that your copy lacks, the replica applies nothing further and reports the reason through its `replication-error` event and `engine.status().syncState.error`. Copy the file again to continue.

Start `primary.ts` before `replica.ts`. When the primary stops, the replica keeps a reconnection timer pending, so the replica's process stays up while the primary is down. The replica's transport dials the primary again after 250 ms and doubles the wait after each failed try, up to 5,000 ms.

## Replicate an encrypted database

The engine reads and writes the file through the connections that you open, so an encrypted node opens each of them under the database key. Create the driver with `encryption: true`, give `sirannon.open` the key function, and pass the key to every `driver.open` call that the engine uses:

```ts
import { readFile } from 'node:fs/promises'
import { ChangeTracker, Sirannon } from '@delali/sirannon-db'
import { betterSqlite3 } from '@delali/sirannon-db/driver/better-sqlite3'
import { PrimaryReplicaTopology, ReplicationEngine } from '@delali/sirannon-db/replication'
import { GrpcReplicationTransport } from '@delali/sirannon-db/transport/grpc'

type KeyLoader = () => Promise<Uint8Array>

const dbPath = './data/orders.db'
const driver = betterSqlite3({ encryption: true })
const loadKey: KeyLoader = async () => new Uint8Array(await readFile('/run/secrets/orders-key'))

const sirannon = new Sirannon({ driver })
const db = await sirannon.open('orders', dbPath, { encryption: { key: loadKey } })

async function startReplication(key: KeyLoader) {
  const writerConn = await driver.open(dbPath, { encryption: { key: await key() } })
  const tracker = new ChangeTracker()
  await tracker.watch(writerConn, 'orders')
  const engine = new ReplicationEngine(db, writerConn, {
    nodeId: 'primary-us-east-1',
    topology: new PrimaryReplicaTopology('primary'),
    transport: new GrpcReplicationTransport({
      host: '0.0.0.0',
      port: 4200,
      tlsCert: './certs/primary.crt',
      tlsKey: './certs/primary.key',
      tlsCaCert: './certs/ca.crt',
    }),
    snapshotConnectionFactory: async () => driver.open(dbPath, { readonly: true, encryption: { key: await key() } }),
    changeTracker: tracker,
  })
  await engine.start()
  return { engine, writerConn }
}

let node = await startReplication(loadKey)
```

The key file in this example contains the 32 raw key bytes, and a secret store that returns those bytes works in the same way.

A key change replaces the database file, which can leave the engine's writer connection on the old file. While an engine is active on a database, `db.changeEncryption` and a restore of that database therefore fail with `REPLICATION_ACTIVE` before they touch any file. To change the key of a node, stop its engine and close its writer connection, make the change, and then start replication again under the new key:

```ts
await node.engine.stop()
await node.writerConn.close()

const loadNewKey: KeyLoader = async () => new Uint8Array(await readFile('/run/secrets/orders-key-2'))
await db.changeEncryption({ key: loadNewKey })
node = await startReplication(loadNewKey)
```

Change one node at a time, so that the rest of the group keeps serving while that node is stopped. An encrypted node sends no batch and no snapshot to a plaintext peer, so encrypt the replicas first, then fail over to one of them, and encrypt the former primary last.

## Compact a node

From feature level 6, call [`compact()`](core.md#compaction) once on the current primary. Keep replication active on every node. Each node needs space for a second file and the writes that arrive during the copy.

```ts
const { bytesBefore, bytesAfter } = await db.compact()
```

The primary keeps accepting writes while the replicas copy the smaller file. Each replica reads from its current file and confirms writes there. The primary sends the pages that changed during the copy before the replicas switch files. Writes wait for the final changes and the file switch. The write concern stays the same.

The call waits for the participating replicas to confirm the switch and returns the sizes of the primary's file. If a replica misses the switch, the primary keeps the smaller file even if the call fails. The replica takes a full copy when it rejoins. Upgrade every in-sync node before you compact the group.

At feature level 5, compact one node at a time. Use the `startReplication` function from the section above.

```ts
await node.engine.stop()
await node.writerConn.close()

await db.compact()
node = await startReplication(loadKey)
```

At level 5, compact the replicas first, then fail over to one of them, and compact the former primary last.

## Write concerns

To request a majority acknowledgement in `primary.ts`, follow the [write concern example](replicated-writes.md#write-concerns).

## Read concern

Use a read concern to say how current a read must be. A node in coordinator mode enforces the read concern and applies `majority` when you pass none, while a node in static mode ignores it.

| Level | What the node must prove |
| --- | --- |
| `local` | The node makes no check, and the read returns local state that a later failover can roll back. |
| `majority` | The node is in the in-sync set and is neither draining nor repairing. |
| `linearizable` | The node is the current primary, and it confirms its authority for the current term with the coordinator before it serves the read. |

When a node can't meet the read concern, the read fails with a code that gives the reason, such as `NODE_NOT_IN_SYNC`, `STALE_PRIMARY`, or `READ_CONCERN_ERROR`, and returns no rows.

```ts
const rows = await engine.query('SELECT id, total FROM orders WHERE id = ?', [1], {
  readConcern: { level: 'linearizable' },
})
```

The [topology-aware client](client.md#topology-aware-routing) fetches `GET /db/{id}/cluster` to get the read concerns that each node currently serves, and it chooses an endpoint for each read from that list.

## Coordinator-backed failover

In coordinator mode, a `ClusterCoordinator` stores the primary's authority, the node sessions, the group state, and the in-sync set. The etcd adapter in the package imports `etcd3`, so install that package:

```bash
pnpm add -E etcd3
```

When the process cannot load `etcd3`, the first call that the engine makes to the coordinator fails with code `COORDINATOR_DEPENDENCY_MISSING`.

Build each coordinator-mode node in the shape of `primary.ts`, and add a coordinator to its engine configuration. This `node-a.ts` is the first of three voting nodes, and its certificate has the common name `orders-node-a`:

```ts
import { readFileSync } from 'node:fs'
import { ChangeTracker, Sirannon } from '@delali/sirannon-db'
import { betterSqlite3 } from '@delali/sirannon-db/driver/better-sqlite3'
import { PrimaryReplicaTopology, ReplicationEngine } from '@delali/sirannon-db/replication'
import { createEtcdCoordinator } from '@delali/sirannon-db/replication/coordinator/etcd'
import { GrpcReplicationTransport } from '@delali/sirannon-db/transport/grpc'

const dbPath = './data/orders.db'
const driver = betterSqlite3()

const writerConn = await driver.open(dbPath)
await writerConn.exec('CREATE TABLE IF NOT EXISTS orders (id INTEGER PRIMARY KEY, total INTEGER NOT NULL)')

const tracker = new ChangeTracker()
await tracker.watch(writerConn, 'orders')

const sirannon = new Sirannon({ driver })
const db = await sirannon.open('orders', dbPath)

const transport = new GrpcReplicationTransport({
  host: '0.0.0.0',
  port: 4200,
  tlsCert: './certs/orders-node-a.crt',
  tlsKey: './certs/orders-node-a.key',
  tlsCaCert: './certs/ca.crt',
})

const coordinator = createEtcdCoordinator({
  hosts: ['https://etcd-1.internal:2379', 'https://etcd-2.internal:2379'],
  keyPrefix: '/sirannon/orders',
  credentials: {
    rootCertificate: readFileSync('./certs/etcd-ca.crt'),
    privateKey: readFileSync('./certs/orders-node.key'),
    certChain: readFileSync('./certs/orders-node.crt'),
  },
})

const engine = new ReplicationEngine(db, writerConn, {
  nodeId: 'orders-node-a',
  topology: new PrimaryReplicaTopology('primary'),
  transport,
  changeTracker: tracker,
  snapshotConnectionFactory: () => driver.open(dbPath, { readonly: true }),
  writeForwarding: true,
  coordinator: {
    clusterId: 'commerce-production',
    groupId: 'orders',
    endpoint: 'https://orders-node-a.internal/db/orders',
    replicationEndpoint: 'orders-node-a.internal:4200',
    coordinator,
    votingDataBearingNodeIds: ['orders-node-a', 'orders-node-b', 'orders-node-c'],
    controller: true,
  },
})

await engine.start()
```

Your etcd cluster has a separate certificate authority, so ask whoever operates that cluster for the three files under `credentials`.

Give every coordinator-mode node a `nodeId` that stays the same across restarts. Put at least three voting data-bearing nodes in the group for automatic write failover, because when one node of a two-node group fails, the remaining node is short of a majority and cannot take over writes. In production, connect to etcd over HTTPS with an authenticated identity, and keep the in-memory coordinator and `allowInsecure: true` for tests.

Each node publishes two addresses in its coordinator session: `endpoint`, which clients use, and `replicationEndpoint`, which the other members of the group dial. The engine takes every member's address from that member's live session, so it refuses `transportConfig.endpoints` in coordinator mode with `TOPOLOGY_ERROR`, and `toClusterStatusInfo` refuses its `endpoints` option in the same way. A node that moves to another machine keeps its `nodeId` and publishes its new addresses when it starts.

### Moving a copy to an empty disk

To move one copy of a group, mark its node as draining with `updateNodeMaintenance` and wait until the coordinator records another node as primary and lists this node outside the in-sync set. Then stop the node and start it on the new disk under the same `nodeId`. Because its file contains no record of a completed sync, the node marks itself repairing before it registers its session, and it copies the data from the primary. Once the copy finishes and you clear the drain, the node asks to rejoin the in-sync set, and the coordinator admits it only when the node has applied every write up to the group's durability point.

Every restart repeats that proof, because a restarted replica leaves the in-sync set and the primary counts only the acknowledgements that arrive over the replica's current connection. A primary that restarts keeps its duty only when its file records the start of the current term and reaches the durability point. Otherwise it marks itself repairing, and the controller promotes an in-sync replica. When every voter has restarted, no replica is in sync, so each voter records the newest write in its file with the coordinator. A voter whose file holds the newest write of enough other voters then joins the in-sync set, and the controller promotes it, so the group returns to service with every write that it confirms at `majority`. In a group at feature level 6, every voter can be back while none of them can prove that it holds all of those writes, for example when a former primary returns with a write that no other voter holds. The group then has no primary, and each voter reports `NO_SAFE_PRIMARY` in a `replication-error` event. From level 7, the primary also records in its file the version of the group's state under which it writes, so that the voters can tell when a former primary's extra write comes from an earlier term. The group can then return to service, and the former primary [undoes that write and keeps a copy of it](#what-conflict-model-does-it-use).

### Starting a group from a backup

A file that you restore from another group's backups contains that group's change log and replication terms. If you start a new group on that file, Sirannon can reconcile the new group's nodes against the old group's history after a failover. Restore the file with `asNewDatabase: true`, as in the [backups guide](backups.md#restoring-as-a-new-database), before you start the new group's first primary on it. The first primary then records the new group's current term with an empty change log, and each replica takes a full copy from it.

### Adding and removing voters

`addVoter` and `removeVoter` on the coordinator change the group's voters only while those voters match the list that you pass as `expectedVoterNodeIds`, and they return `changed: false` when another change commits first. `addVoter` records the node as a pending voter and marks it repairing, so the node counts towards no majority until it finishes a full copy and the coordinator admits it to the voters and the in-sync set in one write.

While a node is pending, the coordinator accepts only the removal of that node. The coordinator refuses to remove the current primary, and it refuses to remove a voter when that would leave fewer in-sync voters than a majority of the voters that remain. A pending voter counts in neither number, so you can always remove one, even from a group that has lost its majority. A removed node refuses reads and writes with `TOPOLOGY_ERROR`, and the primary stops sending it changes. When a voter change commits while a write waits for its majority, the primary acknowledges the write only once a majority of the new voters stores it.

### Restoring etcd from a snapshot

Each node keeps the newest group state that it has read. It orders those states by the etcd revision of the group's record, and it compares revisions only between states from the same etcd cluster, which it recognises by the cluster ID that etcd puts in every reply. A node therefore ignores a reply that etcd sent before a later write, and when it reaches a different etcd cluster, it follows that cluster from its first state without a restart.

Restore etcd from a snapshot with `--initial-cluster-token`, `--bump-revision`, and `--mark-compacted`, following the [etcd recovery guide](https://etcd.io/docs/v3.5/op-guide/recovery/):

```bash
etcdutl snapshot restore snapshot.db --initial-cluster-token orders-etcd-2 --bump-revision 1000000000 --mark-compacted --data-dir /var/lib/etcd-restored
```

Pass a token that no earlier etcd cluster of your deployment uses, both for every restore and for every etcd cluster that you build anew, because etcd derives the cluster ID from it. A restored snapshot contains the sessions and the primary duty that the nodes hold at the time of the backup. Once a node reads a new cluster ID, it replaces its session, and a primary in the restored record accepts a write only after it proves that it holds every confirmed write. Without a new token, the restored cluster can have the same ID as the cluster that it replaces, and a former primary can lead again without that proof.

The bump keeps every revision of the restored cluster above the revisions that the nodes have already read, and marking those revisions compacted ends every watch that the nodes held, so that each node opens its watches again on the restored cluster. According to the etcd guide, a bump of 1,000,000,000 is enough for a snapshot that is a week old on a cluster that takes fewer than 1,500 writes per second.

After a restore, a group can have no primary although every voter is back, and its voters then report `NO_SAFE_PRIMARY` in a `replication-error` event. A backup can mark a voter as repairing even though its copy is complete, so first clear the repairing flag of each voter whose file holds a completed copy, with `updateNodeMaintenance` on the coordinator. If the group has no primary after that, use the same method to set the faulted flag of the former primary whose extra write no other voter holds. Once the group has a primary, clear that flag and set the node's repairing flag in the same call, so that the node takes a full copy and returns to service.

These rules protect a group only when the backup records it at feature level 7. A restore that returns a group to level 6 can lose writes that the group confirms at `majority`. Raise each group to level 7 with `raiseFeatureLevel`, and then take a new etcd backup.

When the nodes reach an etcd cluster that contains none of their sessions, such as one that you built anew, each node registers its session again at its next renewal, which comes every third of its session TTL and at least one second apart. Because of that one-second floor, the engine refuses a `sessionTtlMs` of 1,000 or less with a `RangeError`, since such a session lapses between renewals.

A controller that takes the lease must not promote a replica over a primary whose live session it has not read since taking the lease until one full session lease length, as configured on the controller's node, has passed since it took the lease. That wait gives every node time to register its session again with a coordinator that lost the sessions, such as one restored from a backup or built anew. Once the controller has read the primary's live session, the wait no longer applies to that primary, and the controller can promote a replica on its first check after that session lapses. Every node in a cluster must use the same session lease length, which is `sessionTtlMs`.

### Upgrading a group from 0.4

Upgrade a group whose nodes are on 0.4 one node at a time, and restart each node in place under the same `nodeId`, waiting for it to return to the in-sync set before you move to the next one. Under a steady stream of `majority` writes, a 0.4 primary can keep only itself in the in-sync set, so when it stops the controller can find no replica to promote, and writes fail with `NO_SAFE_PRIMARY` until the primary starts again on the new release with its rows in place. Once every node is on the new release, raise the group's feature level to 2 with `raiseFeatureLevel` on the coordinator, and start no 0.4 node after that.

How each node uses the same coordinator to work out which node takes the group's backups is in [Backups in a replication group](backups.md#backups-in-a-replication-group).

## Host many databases on one node

When a machine serves many databases, such as one database for each tenant, each `ReplicationEngine` that you create registers a separate coordinator session and opens a separate gRPC listener. `ReplicationNode` gives the whole machine one session and one listener. Every database that you attach to it becomes a replication group, which shares that session and one stream to each other machine. Install `@delali/sirannon-sqlite` on every machine, because the node needs that build of SQLite to replicate database pages. Run this `shop-node-a.ts` on the first of three machines. On `shop-node-b` and `shop-node-c`, change the `nodeId`, the certificate, and the addresses, and set `role: 'replica'`:

```ts
import { createHash, timingSafeEqual } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { type Migration, RequestDeniedError, Sirannon } from '@delali/sirannon-db'
import { betterSqlite3 } from '@delali/sirannon-db/driver/better-sqlite3'
import { ReplicationNode } from '@delali/sirannon-db/replication'
import { createEtcdCoordinator } from '@delali/sirannon-db/replication/coordinator/etcd'
import { createServer } from '@delali/sirannon-db/server'

const nodeIds = ['shop-node-a', 'shop-node-b', 'shop-node-c']
const tenants = ['tenant-lagos', 'tenant-osaka', 'tenant-lima']
const migrations: Migration[] = [
  { version: 1, name: 'create_orders', up: 'CREATE TABLE orders (id INTEGER PRIMARY KEY, total INTEGER NOT NULL)' },
]

const coordinator = createEtcdCoordinator({
  hosts: ['https://etcd-1.internal:2379', 'https://etcd-2.internal:2379'],
  keyPrefix: '/sirannon/shop',
  credentials: {
    rootCertificate: readFileSync('./certs/etcd-ca.crt'),
    privateKey: readFileSync('./certs/shop-node.key'),
    certChain: readFileSync('./certs/shop-node.crt'),
  },
})

const driver = betterSqlite3({ rowCounts: true })
const sirannon = new Sirannon({ driver, migrations })
const node = new ReplicationNode({
  nodeId: 'shop-node-a',
  clusterId: 'shop-production',
  coordinator,
  driver,
  transport: {
    host: '0.0.0.0',
    port: 4300,
    tlsCert: './certs/shop-node-a.crt',
    tlsKey: './certs/shop-node-a.key',
    tlsCaCert: './certs/ca.crt',
  },
  endpoint: 'https://shop-node-a.internal',
  replicationEndpoint: 'shop-node-a.internal:4300',
})
await node.start()

for (const tenant of tenants) {
  const db = await sirannon.open(tenant, `./data/${tenant}.db`, { replicated: true })
  await node.attach(db, {
    groupId: tenant,
    role: 'primary',
    votingDataBearingNodeIds: nodeIds,
    writeForwarding: true,
  })
}

const operatorToken = process.env.SHOP_OPERATOR_TOKEN
if (!operatorToken) throw new Error('Set SHOP_OPERATOR_TOKEN')
const expectedHeader = createHash('sha256').update(`Bearer ${operatorToken}`).digest()

const server = createServer(sirannon, {
  host: '0.0.0.0',
  port: 9876,
  replicationNode: node,
  authenticate: ({ headers }) => {
    const header = createHash('sha256').update(headers.authorization ?? '').digest()
    if (!timingSafeEqual(header, expectedHeader)) {
      throw new RequestDeniedError(401, 'UNAUTHORIZED', 'Invalid or missing operator token')
    }
    return { role: 'operator' }
  },
  authorizeClusterStatus: () => true,
})
await server.listen()
```

The server answers only a caller that sends the operator token in its `Authorization` header, and `authorizeClusterStatus` lets that caller read `GET /db/{id}/cluster`, which returns the address of every node. `endpoint` is the address that clients use to reach this server, such as a TLS proxy in front of port 9876.

`node.attach(db, config)` takes `groupId`, `role`, `votingDataBearingNodeIds`, `maxReplicaLagMs`, and the settings of `ReplicationConfig` apart from `nodeId`, `coordinator`, `topology`, `transport`, `transportConfig`, and `maxConcurrentSyncs`, which come from the node. It returns the group's engine, and `node.database(id)` returns the same engine later, so send each write through it, as in `node.database('tenant-lagos')?.execute(sql, params)`.

A new group replicates database pages and starts at feature level 7. The node needs Sirannon SQLite for this, because only that build reads and installs database pages. The better-sqlite3 driver loads it from `@delali/sirannon-sqlite` when you set `rowCounts: true` or `encryption: true`. When you set either option and the package is missing, the driver throws an error as it opens a database, so a node cannot start with that driver in its options. A node whose driver opens a database without Sirannon SQLite registers level 5, so it refuses to attach a database to a group at level 6 or 7 with `PROTOCOL_VERSION_MISMATCH`. A node with Sirannon SQLite registers level 7 and refuses a database whose driver lacks Sirannon SQLite with `REPLICATION_ERROR`.

Set `driver` in the node's options, as the example does, so that the node can check it when it starts. When you leave it out, the node checks the driver of the first database that you attach, or the driver of its pool's registry. Until that check, the node registers level 5. A primary that creates a group in the same cluster waits up to 3 seconds for the check, and it creates the group at level 5 if the node has yet to attach a database by then. When you attach a database whose driver lacks Sirannon SQLite to a node without the option, that node lowers its level to 5, unless it registers level 7 and hosts a group at level 6 or 7. If your databases use different drivers, set the option, because without it the node's level after a restart depends on the driver of the first database that you attach.

From level 6, every copy needs a file on disk and the same encryption key, or no key on any of them, because each replica installs the primary's pages. Set `featureLevel: 5` in the group's settings when your copies use different keys or when a replica is in memory.

The primary creates the group at level 5, which replicates rows, while any shared node in the cluster registers a level below 6. That can happen during a rolling upgrade, when a node on an earlier release holds a live session. The primary also creates a group at level 5 for a database without a file on disk. The primary creates the group at level 6 while such a node registers level 6, which is the highest level of version 0.5.8. Whenever Sirannon chooses level 5, it emits a warning with the code `SIRANNON_ROW_REPLICATION` through `process.emitWarning`. The warning states the reason, with the ID of each node that keeps the group at level 5. Set `featureLevel: 7` in the group's settings if you want the creation to fail while a node lacks that level, or set `featureLevel: 5` to choose row replication without a warning.

A database that belongs to a group at level 6 or 7 holds that group's page history. When you attach such a database as the primary and the coordinator has no record of the group, `node.attach` fails with `REPLICATION_ERROR`, because the group ID, the cluster ID, or the coordinator's key prefix may be wrong. If you want to create the group again from that database, set `featureLevel: 7` in the group's settings.

An existing group keeps its level when you upgrade Sirannon. Once every node in the cluster supports level 6, call `raiseFeatureLevel({ clusterId, groupId, featureLevel: 6 })` on the coordinator. Level 7 stores the [write times of each row](core.md#change-log-retention) in less space and lets a group [recover from more restarts](#moving-a-copy-to-an-empty-disk), so once the group is at level 6 and every node in the cluster supports level 7, call the method again with `featureLevel: 7`. The coordinator checks every node in the cluster, including the nodes that hold no copy of the group, because each of them can become the controller, and a controller on an earlier release removes the fields of a later level when it promotes a replica. For the same reason, start no node on version 0.5.8 or earlier in a cluster that has a group at level 7. The primary goes on accepting writes while it converts the group's database. A raise is permanent, because the coordinator refuses to lower a group's level.

From level 4, each node watches every table that the group creates, including the tables of a migration, and from level 5, the primary replicates the [expiry rules](core.md#row-expiry) that a migration declares. For a group that an earlier release created at level 4, start every node on 0.4.22 or later, then call `raiseFeatureLevel({ clusterId, groupId, featureLevel: 5 })` on the coordinator, because until then the primary refuses a migration that contains a Sirannon pragma with `REPLICATION_ERROR`. With `replicated: true`, Sirannon applies the registry's migrations only on the group's primary, once in each primary term, while the replicas receive the result through replication.

A new group starts only once one copy requests `role: 'primary'`, which is why only `shop-node-a` requests it. After that, the controller gives each group a preferred voter, which a hash of the group ID selects. While the primary is fit and every voter is eligible, the controller moves primary duty to that voter, so the primaries of the groups spread across the machines. The controller acts only on a group with at least three voters, so a group with fewer voters gets no placement, no failover, and no move off a draining machine. `attach` refuses a read-only database, and a group ID or a database ID that is in use on the node, with `TOPOLOGY_ERROR`. A group's `maxChangeBytes` can be at most the node's, which is 64 MiB by default. The node performs at most `maxConcurrentSyncs` first copies and `maxConcurrentBackups` backup copies at once across all of its groups, and both default to 2.

With `replicationNode` set, the server reads each database's execution target and cluster status from its group, unless you set `resolveExecutionTarget` or `getClusterStatus`, and it adds `node.status()` to `GET /health/ready`. That status contains the state of the coordinator connection, the state of the controller, and the number of groups in each health state. The readiness status is `unavailable` while the node has no coordinator session or the active controller is on a release without shared sessions, and otherwise it is the least healthy state among the node's groups.

To take a machine out of service, call `node.setDraining(true)`, after which the controller moves primary duty off that machine and promotes no voter on it. `setDraining` returns once the coordinator records the drain, before the controller moves any primary, so wait until `node.database(id)?.status().health.canWrite` is `false` for every database on the machine before you stop it. Call `node.setDraining(false)` once the machine is back. `node.detach(groupId)` stops one group, while `node.stop()` stops every group and then releases the session and the listener. Before `node.stop()` closes its groups, the node records that it is stopping, so the controller moves primary duty off that machine and promotes no voter on it while it shuts down, even when every machine stops at the same moment. `pool.stop()` writes the same record after it closes its groups, when the node has no other group attached. The node removes the record when it attaches a group or starts a new pool. To shut a machine down, close the server, call `node.stop()` and `sirannon.shutdown()`, and then call `coordinator.close()`, because `node.stop()` leaves the etcd client open.

To move a group from separate engines onto shared nodes, stop that group's engine on every member and start a `ReplicationNode` for the destination cluster on each of them. Then call `node.moveGroup(sourceClusterId, groupId)` on one node, which moves the group's primary, term, durability point, members, and in-sync set in one coordinator write. `moveGroup` returns `false` and moves nothing when a member has no live session in the destination cluster or has one left in the source cluster, or when the destination contains a group with that ID. Attach the database on every node only after `moveGroup` returns `true`, because an attach with `role: 'primary'` before the move creates a new, empty group in the destination cluster, after which the move fails. The primary proves its restart before it accepts a write in the destination cluster.

## Conflict resolution

When a receiving node applies a change to a row that already exists, it passes the local and the incoming versions to the resolver that you configured.

| Strategy | Class | Behaviour |
| --- | --- | --- |
| Last-Writer-Wins | `LWWResolver` | It takes the version with the higher HLC timestamp, deletes included, so a delete wins over a concurrent update only when its timestamp is the later one. It accepts a remote delete on equal timestamps and breaks any other tie by node ID. |
| Field-Level Merge | `FieldMergeResolver` | It merges the columns that only one side changed and uses per-column HLC metadata for a column that both sides changed. Without column metadata, it resolves the whole row by last-writer-wins. |
| Primary Wins | `PrimaryWinsResolver` | It takes the version that the configured primary node wrote, and it resolves any other conflict by last-writer-wins. |

Write a custom resolver as a class with a `resolve(ctx: ConflictContext): ConflictResolution` method.

## Transports

| Transport | Import | Use case |
| --- | --- | --- |
| gRPC | `@delali/sirannon-db/transport/grpc` | Use it for production replication between machines over TLS. |
| In-Memory | `@delali/sirannon-db/transport/memory` | Use it for tests and for several nodes in one process. |
| Custom | A module that you write | Write any class that implements the `ReplicationTransport` interface. |

A `ReplicationTransport` moves change batches, acknowledgements, forwarded writes, and first-sync data between nodes. The client's `Transport` interface is a separate contract, which is in the [client guide](client.md).

## Common questions

### How long does the primary keep changes for an offline replica?

The primary keeps every change that a replica has yet to confirm, however old the change is, so a replica that was offline resumes from the last position that it confirmed. While that replica is away, the primary's change log grows past the [retention window](core.md#change-log-retention).

When a member of a coordinator group will not come back, remove it with `removeVoter`, or mark it as faulted with `updateNodeMaintenance`. The primary then deletes the changes that only that member was holding, and the member takes a full copy if it does return. From feature level 6, a group replicates pages, so an absent member holds no change there.

In static mode, a replica that has confirmed a change holds the log until it confirms the rest. To replace a replica that is lost, start a new one under the same `nodeId`, so that it takes a full copy and the primary can delete the older changes.

After you promote a node in static mode, it holds changes for each remaining replica from the first time that the replica connects to it. When a replica connects after the new primary has deleted changes that the replica needs, the replica takes a full copy automatically. A replica with `initialSync: false` reports an error in place of the copy, and the primary stops keeping changes for that replica after `catchUpDeadlineMs`, which is 10 minutes by default.

### Is this SQLite over a shared network file system?

No, each node opens a separate local SQLite file. Sirannon moves changes between the nodes through a replication transport, while applications reach the data through the HTTP and WebSocket server.

### What kind of replication is it?

Sirannon uses change-log replication, in which it captures each local write and stamps it with a Hybrid Logical Clock timestamp. It then groups those writes into checksummed `ReplicationBatch` messages, which each replica applies by primary key.

A replicated change contains the table, the operation, the primary key, the old row, the new row, the transaction identifier, the node identifier, and the HLC timestamp. A replica applies those row values directly, and it replays SQL only for the schema changes on the allowlist further down this page. A single primary accepts every ordinary write, so Sirannon needs no CRDT.

The WebSocket connection is for applications, which send queries, writes, and CDC subscriptions over it. In production, nodes replicate to each other over `GrpcReplicationTransport`.

### What conflict model does it use?

One primary per replication group serialises the ordinary writes before replication. When a receiving node applies a batch that changes a row that already exists, it calls the resolver that you configured. The built-in choices are last-writer-wins by HLC, `PrimaryWins`, and `FieldMerge` with per-column HLCs.

In coordinator mode, a former primary that returns with writes that no other node received undoes those writes and rejoins the group without an operator, as MongoDB's rollback does. The node keeps a copy of each write that it undid, including before it rebuilds itself through a full copy, and `rolledBackChanges(engine)` returns them so that you can review them and apply again the ones that matter. Once you have reviewed them, `clearRolledBackChanges(engine)` deletes them. From feature level 6, each node keeps these changes in a file next to its database, `<db>.rolled-back-changes`, and backups don't include that file. Sirannon never acknowledged a `majority` write that a former primary undoes this way, because that write never reached a majority of the voters.

### What happens under a network partition?

Static primary-replica mode has no automatic failover, so writes fail until an operator or an external system promotes another node and points the clients at it. In coordinator mode, the controller works from the cluster coordinator's primary terms, node leases, and in-sync sets, and it promotes only a replica that the coordinator lists as in sync. When a node cannot confirm with the coordinator that it has write authority, it rejects every write with an error code.

### What does majority write concern mean?

In coordinator mode, Sirannon counts the configured voting data-bearing nodes in the replication group towards `majority`, including the durable commit on the primary. A majority write remains in the group after an automatic failover that loses only the primary, as long as an eligible in-sync replica remains.

### Does it replicate schema changes?

Yes. Sirannon replicates `CREATE TABLE`, `DROP TABLE`, `ALTER TABLE` with `ADD COLUMN`, `RENAME TO`, `RENAME COLUMN`, or `DROP COLUMN`, `CREATE INDEX`, `CREATE UNIQUE INDEX`, `DROP INDEX`, `CREATE TRIGGER`, `DROP TRIGGER`, `CREATE VIEW`, and `DROP VIEW`. Before it executes the statement, the primary refuses a string that contains a second statement, `CREATE TABLE ... AS SELECT`, extension loading, and the file and blob functions with `REPLICATION_ERROR`. It refuses a temporary object or a reserved `_sirannon` or `sqlite_` name with `FORBIDDEN_SQL`, so that every replica keeps the same schema as the primary. Change capture follows a renamed table, a renamed column, and a dropped column, so the writes after the change keep replicating.

In a coordinator group, the primary accepts triggers, views, renames, and column drops only once an operator raises the group's feature level to 3, and the coordinator raises it only when every member is on a release that replays them. A static-mode group has no feature level, so upgrade the replicas before the primary: a replica on an older release refuses the batch that contains such a change and applies nothing more from that primary until you upgrade it.

### In which order do I upgrade a static-mode group?

Upgrade every replica before the primary. When a transaction makes more changes than `batchSize`, the primary divides it between consecutive batches, and each replica commits all of those batches together. A replica on 0.5.8 or an earlier release refuses such a batch with `BATCH_VALIDATION_ERROR` and applies nothing from it. That replica therefore stays at an earlier transaction until you upgrade it, after which it catches up.

On 0.5.8 and earlier releases, a static-mode replica can keep an old value when one transaction changes the same row in two different batches. The upgrade leaves that value in place. Once the primary has the new release, start each replica with an empty file under the same `nodeId`, so that it takes a full copy of the correct rows.

### Does a trigger run twice when its rows replicate?

No. A trigger fires on the node that takes the write. When every table that a trigger writes to is watched, the rows that it writes reach each replica as changes, so a replica silences the trigger while it applies changes and while it loads a first copy. Sirannon stores such a trigger with an extra `WHEN` condition that reads `_sirannon_trigger_silence`, and every node stores the same statement. When every table that a trigger writes to is unwatched, such as a search index that the trigger keeps in step, the primary never sends its rows, so the trigger fires on every node for each change that the node applies. The primary refuses a trigger that writes to both kinds with `REPLICATION_ERROR`, and the change tracker refuses, with `CDC_ERROR`, a watch or an unwatch that would leave a trigger writing to both kinds. After a failover, the triggers on the new primary fire for every write that it takes.

### What happens with foreign keys and unique constraints?

SQLite enforces the constraints on each node, so every replicated change must satisfy them there. Because one primary serialises the writes, two concurrent writes can't conflict on a unique key in normal operation. A replica checks foreign keys when each applied transaction commits, because the row that a trigger writes into a child table can come before its parent row within one transaction. During first sync, the source sends the tables in foreign-key order. A joining node turns foreign keys off while it wipes its tables and copies the new data, and it turns them back on once the copy completes.

### Is Sirannon local-first or multi-writer today?

Sirannon replicates from one primary to its replicas. You pick a conflict resolver to set how a receiving node applies a change to an existing row, but whichever resolver you pick, the replication engine accepts ordinary writes on one node only. For offline-first end-user devices, read the [device sync guide](device-sync.md).

The `ReplicationOptions`, `CoordinatorModeConfig`, and `TransportConfig` tables are in the [configuration reference](configuration.md).
