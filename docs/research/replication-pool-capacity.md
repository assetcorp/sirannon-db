# When a full replication pool can safely make room

A pool with 192 open groups refused database 193 even though every caller had finished. Each group had time left on its five-minute idle deadline. The [failover contract](../../packages/spec/09-failover.md) requires both the refusal and the full wait. This proposal needs an exception to those two rules.

## Proposed rule

Allow the pool to close the least recently used eligible group early when a request for a registered group reaches `maxOpen`. Keep the limit in force throughout the close and the next open. Return `WRITE_OVERLOADED` when no group can close safely. Keep the configured idle timeout for releases without a waiting request.

[MySQL's table cache](https://dev.mysql.com/doc/refman/8.0/en/table-cache.html) selects unused tables in order of last use. Sirannon already [orders local databases by last access](../../packages/ts/src/core/lifecycle/manager.ts). Replication adds a condition that a local registry cannot check. A caller can finish while another voter needs the group for a copy or acknowledgement.

## Admission on three voters

1. Validate the ID and resolve the registration before displacing a group. Combine concurrent requests for the same ID into one open. Apply the same rules to [eligible requests from peers](../../packages/ts/src/replication/node.ts) and local requests. Limit background recovery to empty places.
2. Count opens, closes, and promotion records against the cap. Reserve one candidate per waiting admission. Order candidates by the last caller's release, independently of any delay after a failed backup. Skip groups with callers, row expiry, or work in progress. Recheck [the existing release conditions](../../packages/ts/src/replication/node/idle-group.ts) before and after any asynchronous work.
3. Check that the session lease is live and that the node has confirmed its history for the current term. A primary must hold authority and have an acknowledgement of its latest write from every other member on the current connections. Let the coordinator finish any handover before checking again. Closing a settled file under the same lease can preserve the primary term. A replica must wait until its connection to the primary for that group closes.
4. Finish pending backup capture. If the store fails, report the error, keep the file open, and try the next candidate. If a caller returns or the lease, term, or write position changes, abandon that choice. Count the place as occupied until the close completes. Claim the free place before another admission can use it.
5. The primary's close lets the other voters release their corresponding replicas. If a new group invitation reaches a full voter first, retry the invitation when the voter can make room. A voter with only connected replicas must refuse local admission until a primary closes a group. Letting it break that connection would require a separate change to the failover contract.

The acceptance test should hold a client connection open, touch an older group, and request more groups than the cap on all three voters. Check which file closes first and verify every acknowledged row on disk and in a restored backup. Repeat with an unavailable destination, a slow replica, duplicate requests, and a lease change during capture. No voter may exceed the cap, even while a file closes.

## What the measurements cover

I adapted the [hosted load test](../../loadtest/hosted.mjs) locally to fill every slot. The usual test reserves places and retries before a request can reach the limit. Three processes each used four shared writer workers, an encrypted file per group, a 64 KiB SQLite cache setting, and a local backup destination. Each batch created 48 groups with all three acknowledgements. I measured process CPU over ten idle seconds and resident memory after garbage collection at 48 and 192 open groups per process.

| Measurement | Before | With deadlines and a shared cache budget |
| --- | ---: | ---: |
| Groups open per voter at the first refusal | 192 | 192 |
| CPU per database per second across three voters at 192 groups | 0.147 ms | 0.097 ms |
| Mean resident memory per voter at 192 groups | 434.16 MiB | 424.45 MiB |
| Extra resident memory per open copy between 48 and 192 groups | 1.11 MiB | 1.08 MiB |
| Extra main-thread JavaScript heap per copy | 75.72 KiB | 76.44 KiB |

The CPU figure includes shared node work. The memory figure divides the change in mean resident memory by 144. It includes SQLite, worker heaps, and allocator overhead, so it cannot isolate each component or predict a host application's total memory.

The [node transport](../../packages/ts/src/transport/grpc/node-transport.ts) shares a stream per peer for peers that support multiplexing. The [sender](../../packages/ts/src/replication/engine/sender-loop.ts) reuses the latest batch within a send pass. The [replication writer](../../packages/ts/src/replication/node/pooled-writer.ts) borrows the database writer, and the [connection pool](../../packages/ts/src/core/connection-pool.ts) opens readers on demand.

Each [writer worker](../../packages/ts/src/core/worker/session.ts) keeps up to 128 statements that its connections have used only once. At 192 connections on four workers, that cuts the maximum for those statements from 24,576 to 512 per voter. Once a connection reuses a statement, only its separate limit of 128 entries applies. This keeps one database's setup queries from displacing another database's repeated queries. Each statement stays with the connection that prepared it.

With the new scheduler, I measured 11 rounds of one idempotent write per database with all three acknowledgements. The median for 192 writes was 1,256 ms with the previous cache and 283 ms with the new one. Times on this shared host varied between 591 and 2,228 ms with the previous cache and between 171 and 329 ms with the new one. Contention and the pause to measure idle memory before the second series can affect these times, so the samples cannot establish a speedup.
