# Replication across nodes

Replication adds read replicas behind one primary, which receives every write. Primary-replica replication and automatic failover through etcd are both stable.

The gRPC transport uses the peer packages `@grpc/grpc-js`, `@bufbuild/protobuf`, and `grpc-health-check`, while the etcd coordinator uses the peer package `etcd3`.

1. Read `distributed-replication.md` in the versioned documentation, and take every option from the types for `@delali/sirannon-db/replication`, `/transport/grpc`, and `/replication/coordinator/etcd`.
2. Build the group on `InMemoryTransport` from `@delali/sirannon-db/transport/memory` first, since it works without certificates. Switch to `GrpcReplicationTransport` with mutual TLS once the group behaves as the user expects.
3. For groups on a `ReplicationNode`, install `@delali/sirannon-sqlite` on every node, and create the better-sqlite3 driver with `rowCounts: true` or `encryption: true`. Every new group then replicates database pages and starts at feature level 7, or at level 6 while level 6 is the highest that some node in the cluster supports. While any node in the cluster supports only a level below 6, Sirannon creates the group with row replication and emits a warning with the code `SIRANNON_ROW_REPLICATION`. A node whose driver opens databases without the package supports level 5, while a driver with either option throws an error as it opens a database when the package is missing. An existing group keeps its level until you call `raiseFeatureLevel` on the coordinator, which is permanent.
4. Route clients with `TopologyAwareClient` from `@delali/sirannon-db/client/topology`, which sends writes to the primary and reads to eligible replicas.

When a peer package is missing, the gRPC transport throws `TRANSPORT_DEPENDENCY_MISSING` as it connects, and the etcd coordinator throws `COORDINATOR_DEPENDENCY_MISSING` on its first call. On 0.3.3, the import itself fails.
