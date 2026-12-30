# Sirannon Replication Transport Specification

The transport layer carries replication messages between Sirannon nodes. Every implementation must support the transport interface; the gRPC wire protocol is the normative network format for cross-implementation interoperability. This document covers node-to-node replication transport only. The HTTP and WebSocket transports in the client SDK connect applications to a server and are separate (see [06-client.md](06-client.md)); WebSocket is not a replication transport.

---

## Replication Transport Interface

```text
ReplicationTransport {
  connect(localNodeId: string, config: TransportConfig): async -> void
  disconnect(): async -> void

  send(peerId, batch): async -> void
  broadcast(batch): async -> void
  sendAck(peerId, ack): async -> void
  forward(peerId, request): async -> ForwardedTransactionResult

  requestSync(peerId, request): async -> void
  sendSyncBatch(peerId, batch): async -> void
  sendSyncComplete(peerId, complete): async -> void
  sendSyncAck(peerId, ack): async -> void

  onBatchReceived(handler): void
  onAckReceived(handler): void
  onForwardReceived(handler): void
  onSyncRequested(handler): void
  onSyncBatchReceived(handler): void
  onSyncCompleteReceived(handler): void
  onSyncAckReceived(handler): void
  onPeerConnected(handler): void
  onPeerDisconnected(handler): void

  peers(): ReadonlyMap<string, NodeInfo>

  setPeerEndpoints?(endpoints: ReadonlyMap<string, string>): void
  refusePeer?(peerId, error): async -> void
}

TransportConfig { endpoints?: List<string>, localRole?: 'primary' | 'replica',
                  groupId?, primaryTerm?: number, protocolVersion?, encrypted?: boolean, metadata? }

NodeInfo { id, groupId?, role: 'primary' | 'replica', primaryTerm?: number,
           protocolVersion?, joinedAt: number, lastSeenAt: number,
           lastAckedSeq: number, encrypted: boolean, metadata? }
```

The engine supplies `localRole` from the configured topology, and in coordinator mode also `groupId`, `primaryTerm`, and `protocolVersion`. The engine supplies `encrypted` from its database, and the transport must send it in every `Hello`, sending false where it is absent. Peers are addressed by node ID. After `disconnect`, every send method fails with `TRANSPORT_ERROR`, as does a send to a peer that is not connected. `forward` is a request-response call bounded by a deadline (default 30,000 ms).

In coordinator mode the engine passes no `endpoints` in `TransportConfig`. It calls `setPeerEndpoints`, where the transport provides it, with every other member's replication address keyed by node ID, whenever those addresses change. The transport then dials those addresses.

`refusePeer` ends every `Replicate` and `Sync` stream with that peer, carrying the error's code. The gRPC transport must end each stream that it serves with status `FAILED_PRECONDITION` and the trailer `sirannon-error-code` set to that code, and must cancel each stream that it opened.

---

## gRPC Wire Protocol (Normative)

Two nodes in different languages must interoperate over this protocol.

```protobuf
syntax = "proto3";
package sirannon.replication.v1;

service Replication {
  rpc Replicate(stream ReplicationMessage) returns (stream ReplicationMessage);
  rpc Sync(stream SyncMessage) returns (stream SyncMessage);
  rpc Forward(ForwardRequest) returns (ForwardResponse);
}

message ColumnValue {
  oneof kind {
    bool   null_value   = 1;
    string string_value = 2;
    int64  int_value    = 3;
    double float_value  = 4;
    bytes  blob_value   = 5;
    bool   bool_value   = 6;
  }
}

message RowData { map<string, ColumnValue> fields = 1; }
message HlcRange { string min = 1; string max = 2; }

message ReplicationChange {
  string  table         = 1;
  string  operation     = 2;
  string  row_id        = 3;
  RowData primary_key   = 4;
  string  hlc           = 5;
  string  tx_id         = 6;
  string  node_id       = 7;
  RowData new_data      = 8;
  RowData old_data      = 9;
  string  ddl_statement = 10;
}

message BatchPayload {
  string source_node_id = 1;
  string batch_id       = 2;
  int64  from_seq       = 3;
  int64  to_seq         = 4;
  HlcRange hlc_range    = 5;
  repeated ReplicationChange changes = 6;
  string checksum       = 7;
  string group_id       = 8;
  int64  primary_term   = 9;
  int64  after_seq      = 10;
  repeated int64 change_seqs = 11;
  optional bool  tx_continues = 12;
}

message AckPayload {
  string batch_id     = 1;
  int64  acked_seq    = 2;
  string node_id      = 3;
  string group_id     = 4;
  int64  primary_term = 5;
  string copy_request_id = 6;
  optional int64 history_term = 7;
}

message Hello {
  string node_id          = 1;
  string role             = 2;
  string group_id         = 3;
  int64  primary_term     = 4;
  string protocol_version = 5;
  bool   encrypted        = 6;
  optional bool multiplexing = 7;
  optional bool history_term_reports = 8;
}

message GroupOpen {
  string group_id         = 1;
  string role             = 2;
  int64  primary_term     = 3;
  string protocol_version = 4;
  bool   encrypted        = 5;
  string open_id          = 6;
  optional bool history_term_reports = 7;
  optional bool live_compaction = 8;
  optional string storage_name = 9;
}

message CompactionCancel {
  string group_id = 1;
  int64 primary_term = 2;
  string request_id = 3;
}

message GroupClose {
  string group_id   = 1;
  string open_id    = 2;
  string error_code = 3;
  string message    = 4;
}

message ReplicationMessage {
  oneof payload {
    Hello hello = 1;
    BatchPayload batch = 2;
    AckPayload ack = 3;
    GroupOpen group_open = 4;
    GroupClose group_close = 5;
    PagePart page_part = 6;
    PagePart compact_part = 7;
    SyncAckPayload compact_ack = 8;
    PagePart compact_commit = 9;
    CompactionCancel compact_cancel = 10;
    StorageRoot storage_root = 11;
  }
}

message SyncRequestPayload {
  string request_id                 = 1;
  string joiner_node_id             = 2;
  repeated string completed_tables  = 3;
  string group_id                   = 4;
  int64  primary_term               = 5;
  bool   supports_stream_verification = 6;
  HistoryPointPayload history_tail  = 7;
}

message HistoryPointPayload {
  string hlc   = 1;
  string tx_id = 2;
}

message SyncBatchPayload {
  string request_id             = 1;
  string table                  = 2;
  int32  batch_index            = 3;
  repeated RowData rows         = 4;
  repeated string schema        = 5;
  string checksum               = 6;
  bool   is_last_batch_for_table = 7;
  string group_id               = 8;
  int64  primary_term           = 9;
  int32  total_tables           = 10;
}

message SyncCompletePayload {
  string request_id  = 1;
  int64  snapshot_seq = 2;
  repeated SyncTableManifest manifests = 3;
  string group_id    = 4;
  int64  primary_term = 5;
  HistoryPointPayload history_point = 6;
  bool   resumed     = 7;
}

message SyncTableManifest {
  string table       = 1;
  int32  row_count   = 2;
  string pk_hash     = 3;
  string batch_digest = 4;
}

message SyncAckPayload {
  string request_id    = 1;
  string joiner_node_id = 2;
  string table         = 3;
  int32  batch_index   = 4;
  bool   success       = 5;
  string error         = 6;
  string group_id      = 7;
  int64  primary_term  = 8;
}

message SyncMessage {
  oneof payload {
    Hello hello = 1;
    SyncRequestPayload  sync_request  = 2;
    SyncBatchPayload    sync_batch    = 3;
    SyncCompletePayload sync_complete = 4;
    SyncAckPayload      sync_ack      = 5;
  }
}

message Statement {
  string sql = 1;
  map<string, ColumnValue> named_params = 2;
  repeated ColumnValue positional_params = 3;
}

message ForwardRequest {
  string request_id  = 1;
  repeated Statement statements = 2;
  string group_id    = 3;
  int64  primary_term = 4;
  string write_concern_level = 5;
  uint32 write_concern_timeout_ms = 6;
}

message StatementResult { int32 changes = 1; int64 last_insert_row_id = 2; }

message ForwardResponse {
  string request_id  = 1;
  repeated StatementResult results = 2;
  string error       = 3;
  string group_id    = 4;
  int64  primary_term = 5;
  string error_code  = 6;
}
```

### Page Transfers

[Object storage](10-object-storage.md#messages) defines `StorageRoot`, `GroupOpen.storage_name`, and the fields that a storage group adds to the messages in this section.

For [page replication](03-replication.md#page-replication), the primary must send live commits in `ReplicationMessage.page_part` and full sync snapshots in `SyncMessage` field 6.

For [live compaction](09-failover.md#live-compaction), both peers must set `GroupOpen.live_compaction` to true.

- The primary must send the private snapshot in `compact_part` with the proposed replacement commit ID as `request_id`.
- The primary must keep at most eight unacknowledged parts per replica.
- Each later change in `compact_part` must advance the private copy from its previous commit to the last commit that the change includes.
- The replica must acknowledge each part in `compact_ack` under the snapshot request ID or the change's commit ID.
- The replica must verify the snapshot or apply the change before acknowledging its last part.
- The primary must wait for that acknowledgement before sending the next change.
- The primary must send the final change in `compact_commit` with the proposed ID and the last live commit as `previous_id`.
- The replica must discard the private copy on a matching `compact_cancel`.

```text
PagePart {
   1 group_id:       string
   2 primary_term:   int64
   3 commit_id:      string
   4 previous_id:    string
   5 sequence:       int64
   6 page_size:      uint32
   7 database_pages: uint32
   8 request_id:     string
   9 part_index:     int64
  10 last:           boolean
  11 data:           bytes
  12 checksum:       bytes
}
```

- Both peers must encode commit IDs as 32 lowercase hexadecimal digits.
- Both peers must apply the [shared stream rules](#shared-streams) to each pending commit as one batch.
- The primary must set `sequence` to the highest change-log sequence that it has assigned through that commit, or zero if it has assigned none.
- The primary must set `database_pages` to the final page count.
- The receiver must enforce SQLite's page size and page count limits and the database's [size limit](02-core.md#size-limit).
- For a snapshot, the primary must set `request_id` to the non-empty sync or compaction request ID and leave `previous_id` empty.
- For a commit, the primary must set `previous_id` to the preceding commit ID and leave `request_id` empty.
- The primary must encode each page in `data` as its unsigned four-byte big-endian page number followed by `page_size` bytes.
- The primary must omit SQLite's lock-byte page.
- The primary must send non-empty parts with consecutive indices from zero within the [message size limit](#message-size).
- The primary must repeat fields 1 to 8 unchanged in every part.
- The primary must set `last` to true and include `checksum` on the final part only.
- Both peers must compute `checksum` as SHA-256 over fields 1 to 8 once in field order followed by all `data` bytes in part order.
- For this digest, both peers must use fixed-width big-endian integers and prefix each UTF-8 string with its four-byte big-endian byte count.
- The receiver must reject a transfer that violates the field, ordering, size, or checksum rules.
- The receiver must reject incomplete pages, page numbers outside 1 to `database_pages`, and page numbers that fail to increase.
- The receiver must verify that a snapshot includes every page except the lock-byte page.
- The receiver must discard an incomplete transfer when the stream, group opening, or term changes.
- The replica must echo each snapshot part's index in optional `int64` field 9, `SyncAckPayload.part_index`, with an empty `table` and zero `batch_index`.
- The primary must count a `SyncAck` only towards transfer progress.
- To resume, the replica must report its installed position in optional `SyncRequestPayload` fields 8 and 9, `commit_id` of type `string` and `sequence` of type `int64`.
- The primary must treat two absent fields as a full copy request and reject a request with only one field.
- On success, the primary must return the snapshot or resume position in `SyncCompletePayload` string field 8, `commit_id`, and `snapshot_seq` with no manifests.
- The primary must set `resumed` to true only for an accepted resume.
- On a refused resume, the primary must send `SyncComplete` with `resumed` false, an empty `commit_id`, and zero `snapshot_seq`.
- The replica must match the request ID, commit ID, and sequence in `SyncComplete` before it installs a sync snapshot or resumes.
- In `AckPayload`, the replica must set string field 8, `commit_id`, to the installed commit ID and `acked_seq` to its sequence.
- The replica must set `batch_id` to the commit ID for a commit and leave it empty for a position report.
- In a position report, the replica must set optional `int64` field 9, `commit_version`, and optional string field 10, `commit_store_id`, to the version and store ID that its database records, or leave both unset when it records none.
- From level 7, a voter whose file holds no completed copy must send an empty `commit_id` and a zero `acked_seq` in its position report.

### Value Encoding on the Wire

A `ColumnValue` carries the native SQLite value with no tagged envelope: null, string, 64-bit integer, double, byte array, or boolean. Any integer decodes back as a 64-bit integer. An absent `group_id` or `primary_term` encodes as the empty string or 0 and decodes back to absent. An absent `historyTail` or `historyPoint` leaves its field unset, an absent `resumed` encodes as false, and an absent `copyRequestId` encodes as the empty string; a receiver that predates these fields ignores them. An absent `multiplexing`, `history_term_reports`, or `tx_continues` encodes as false, an absent `history_term` leaves its field unset, and an empty `change_seqs` states that the batch holds every sequence from `from_seq` to `to_seq`. A `Statement` carries either `named_params` or `positional_params`; when both are populated, the receiver uses `named_params`. An absent write concern encodes as an empty `write_concern_level`, and an absent `timeoutMs` as 0; the receiver rejects any level other than `local`, `majority`, or `all`. A failed `Forward` sets `error` to the message and `error_code` to the error's code, and the forwarding node raises an error with that code, so that its caller receives `STALE_PRIMARY` or `WRITE_CONCERN_ERROR` as the primary raised it.

### Term Fields

`group_id` and `primary_term` are required when coordinator mode is enabled and may be empty in static mode. The transport carries these fields; the replication engine enforces term fencing and rejects a stale term with `STALE_PRIMARY` (see [09-failover.md](09-failover.md#term-fencing)).

---

## Connection Model

In static mode the primary runs the gRPC server and replicas connect as clients: a replica opens the `Replicate` bidirectional stream (the primary writes batches, the replica writes acks), calls `Forward` as a unary RPC, and opens the `Sync` bidirectional stream for first sync. A node starts its gRPC server when its local role is `primary` or a `groupId` is configured. In coordinator mode every data-bearing node may expose the server, and replicas replicate from the current recorded primary; when the primary changes, replicas close stale streams and connect to the new primary for the new term. On stream loss the transport redials that endpoint while it stays connected, waiting longer before each attempt and returning to the shortest wait once the endpoint answers, and it stops dialling once the transport disconnects. Every gRPC client must send an HTTP/2 keepalive ping every `keepaliveIntervalMs` while its connection is open, and it must treat the connection as lost when a ping stays unanswered for `keepaliveTimeoutMs`. The server must accept a ping as often as every 1,000 ms, which is the lowest `keepaliveIntervalMs` that a node accepts, so that it never closes a connection for pinging too often. A pending redial must hold the host process open, so a replica whose primary stops stays up until it reconnects. A transport that disconnects stops its gRPC server within a bounded time and cancels any stream a peer still holds open, so a node reconnects without waiting on that peer.

### Peer Identity

The first message on every `Replicate` or `Sync` stream must be a `Hello` carrying the sender's `node_id`, `role`, and `encrypted`, and in coordinator mode also `group_id`, `primary_term`, and `protocol_version`. A node must not send or accept any other message before the `Hello`. The server sends a `Hello` back when the first client `Hello` arrives. If the first message is not a `Hello`, the receiver terminates the stream. A client must receive the server's `Hello` on both its `Replicate` and `Sync` streams within `helloTimeoutMs` of opening them, and otherwise it must close the connection and redial as it does on stream loss. A server must terminate a stream whose first message takes longer than `helloTimeoutMs` to arrive. When mutual TLS is enabled, the authenticated peer identity must match the node identity through the certificate common name.

### Stream Invariant

At most one active `Replicate` stream per peer. When a new stream opens for a peer that already has one, the server ends the old stream before accepting messages on the new one.

### Shared Streams

- A node that hosts groups through one shared session (see [09-failover.md](09-failover.md#shared-node-sessions)) must set `multiplexing` in every `Hello`.
- Between two such nodes, only the node with the lower node ID opens a `Replicate` stream, with a `Hello` that carries only `node_id` and `multiplexing`, and that stream carries the batches and acknowledgements of every group that both nodes host.
- A node that receives a `Hello` without `multiplexing` must open one `Replicate` stream per group with that peer.
- Each node must send a `GroupOpen` on the shared stream for every group that it hosts with the other node as a member, with `open_id` set to its session lease ID, `/`, and a random UUID, and must answer a `GroupOpen` with its own when it has sent none for that group.
- A node must accept a group's batches and acknowledgements from a peer only after it accepts that peer's `GroupOpen` for the group, and only while the peer's live session holds the lease at the start of `open_id`.
- A node must refuse a `GroupOpen` with a `GroupClose` that carries its `open_id` and `TOPOLOGY_ERROR` when the node hosts no such group, the peer is not a member, `open_id` starts with a lease other than the peer's live session lease, or `role` is neither `primary` nor `replica`, and with `ENCRYPTION_REQUIRED` when the node's database is encrypted and `encrypted` is false.
- A receiver must send a `GroupClose` for a peer's group when the peer sends a batch of that group while `maxPendingBatches` of its batches are pending, or a batch over the group's size limits (see [Message Size](#message-size)).
- After a receive window overflow, the receiver must send a fresh `GroupOpen` once the pending batches settle if both nodes remain connected members of the group.
- A node must discard queued messages for the opening that a matching `GroupClose` ends.
- A node must count acknowledgements only towards the opening on which it received them.
- A node must also send a `GroupClose` through `refusePeer` and when it stops hosting the group.
- A `GroupClose` ends one group between two nodes and leaves the other groups on the stream open.
- Each first sync uses a separate `Sync` stream, whose `Hello` carries the group's `group_id`, `role`, `primary_term`, `protocol_version`, `encrypted`, `multiplexing`, and `history_term_reports`.

### Message Size

A node must accept a gRPC message of up to its `maxChangeBytes` (see [03-replication.md](03-replication.md#configuration-and-defaults)) plus 65,536 bytes and must send no larger message. A sender must close a batch before it passes 1,048,576 encoded bytes, or `maxChangeBytes` when that is smaller, and must send a single change that exceeds that target as a batch of its own.

---

## Authentication

Implementations must support mutual TLS. The gRPC server sends a certificate and, when a CA certificate is configured, verifies client certificates; a client sends a client certificate. An insecure mode with no TLS may be provided for local development; it is non-normative and requires explicit opt-in. TLS is on by default.

Production coordinator access must use TLS, authenticated Sirannon identities, a dedicated coordinator key prefix per cluster, and credentials limited to that prefix. Insecure coordinator access is allowed only for development and test.

---

## Health, Shutdown, and Local Transports

The gRPC server must serve the `grpc.health.v1.Health` service, reporting the `sirannon.replication.v1.Replication` service, and set it to not-serving on disconnect. On shutdown the server stops accepting new streams and lets in-flight `Forward` RPCs finish before closing; `Replicate` and `Sync` streams may be terminated immediately.

For tests and single-process multi-node runs, an implementation may provide an in-memory transport (direct calls, asynchronous delivery) and a simulated transport (configurable delay, reordering, dropping, and seeded randomness for reproducibility). Both are non-normative and their behaviour is implementation-defined.

---

## Transport Configuration

| Parameter | Default | Description |
|-----------|---------|-------------|
| `host` | `0.0.0.0` | Listening address for the gRPC server |
| `port` | 0 (OS-assigned) | Listening port |
| `tlsCert` | required unless insecure | TLS certificate file |
| `tlsKey` | required unless insecure | TLS private key file |
| `tlsCaCert` | optional | CA certificate; when set, client certificates are verified |
| `insecure` | `false` | Disable TLS and authentication (development only) |
| `forwardDeadlineMs` | 30,000 | Deadline for `Forward` RPCs |
| `helloTimeoutMs` | 10,000 | Longest wait for the peer's `Hello` on a `Replicate` or `Sync` stream |
| `keepaliveIntervalMs` | 10,000 | Interval between keepalive pings on each client connection, at least 1,000 |
| `keepaliveTimeoutMs` | 10,000 | Wait for a ping's answer before the client treats its connection as lost |
