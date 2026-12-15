# How to read a snapshot before the full database arrives

A customer who looks up one order in a 10 GB backup can wait over a minute for Sirannon to restore it. The lookup itself took less than 2 ms in both 10 GB measurements below. I propose a read-only snapshot that fetches the pages for the query while Sirannon restores the full file in the background.

## How long the first row took

I used the S3 interface of SeaweedFS 4.58 in Docker over loopback. Node's SQLite driver created a table with an integer primary key and a random 3,500-byte value in each row. I inserted one row per 4,096 bytes of target size, rounding up. Sirannon backed up each plaintext file through the better-sqlite3 driver. Each backup held one full copy with a SHA-256 fingerprint and no later changes.

For each pass I called `restoreBackup` with a fresh path, opened that path through `Sirannon.open`, and called `Database.query` with `SELECT id, length(payload) AS bytes FROM parcels WHERE id = ?`. I checked the last ID and the length against the inputs. The total starts before restore planning and ends when the query returns.

| Full copy | History reads | Restore | Open | First query | Total |
| --- | --- | ---: | ---: | ---: | ---: |
| 1,002,512,384 bytes in 60 pieces | Sequential | 16.365 s | 1.42 ms | 0.52 ms | 16.367 s |
| Same copy | Concurrent | 3.675 s | 3.43 ms | 0.53 ms | 3.679 s |
| 10,025,582,592 bytes in 598 pieces | Sequential | 102.349 s | 10.46 ms | 1.19 ms | 102.361 s |
| Same copy | Concurrent | 73.307 s | 12.69 ms | 0.75 ms | 73.320 s |

Each large file had one chain, so both versions issued one request at a time. These are single samples on a shared machine. The second pass reused the objects from the first pass, without flushing caches. The difference between passes cannot establish a speedup. Even with zero overhead, a one-second download would need 8.02 Gbit/s for the smaller file and 80.20 Gbit/s for the larger one.

A separate database held 500 rows with 32-byte values and 21 full copies. Across 11 calls to `readBackupChains`, the median fell from 48.87 ms to 11.68 ms. Across five restores per version, the median fell from 57.04 ms to 13.10 ms. The destination saw at most eight simultaneous requests. The [history reader](../../packages/ts/src/core/backup/chain.ts) can overlap these small reads because each record has a position in the result.

## What a snapshot would promise

A caller would explicitly choose a read-only view at a backup boundary and receive the capture time and chain ID with the handle. An order that a customer placed after that boundary might be absent. A request for current data, a majority read, a subscription, or a write must wait for the normal database to become ready. A caller that requests a new database with separate replication history must wait for the full restore to detach that history.

[Neon's page server](https://neon.com/storage) supplies pages to compute from an SSD cache backed by object storage. [Turso](https://turso.tech/what-is-turso) fetches 128 kB segments on demand. [AWS describes how Turso caches reads on local NVMe](https://aws.amazon.com/blogs/storage/how-turso-built-a-transactional-database-using-amazon-s3-express-one-zone/). Sirannon can use the same read pattern for an immutable snapshot while its existing replication system handles live writes.

## Publish a verifiable view of each capture

The [destination interface](../../packages/ts/src/core/backup/destination.ts) permits replacement at a piece index. The [file reader](../../packages/ts/src/core/backup/restore-fetch.ts) checks the byte count and any fingerprint after the last piece. A fingerprint for a whole file cannot authenticate an isolated page.

1. At backup time, publish immutable object versions and an authenticated index. Bind its root to the tenant, database, group, primary term, chain, capture sequence and time, key identifier, page size, and committed file length. Publish the root last through a trusted catalogue with a conditional write. A crash before publication can leave unused objects, but a reader can select only a complete root.
2. Follow the [restore planner](../../packages/ts/src/core/backup/chain-queries.ts) when choosing the highest eligible term and latest full copy in that term. Check the sequence and [log continuity](../../packages/ts/src/core/backup/restore-apply.ts) through the requested boundary. Pin the root and its object versions against deletion for the lifetime of the handle and the background restore. If the pin expires, stop new reads until the same versions are available again.
3. Build the page index during capture. Validate the log generation, salts, frame checksums, and commit boundaries. For each page, retain the last committed frame through that capture or its location in the base copy. Apply each committed truncation before indexing later growth so that deleted pages cannot reappear. Publish a new root that shares unchanged index blocks with the previous capture. This keeps the first query independent of the number of log frames.
4. Start with aligned 128 KiB ranges for the base file. At 4 KiB per page each range covers 32 pages. The larger sample needs 76,490 ranges, so even the 32-byte hashes alone take 2.33 MiB. Fetch only the authenticated index blocks on the path to each requested range. Store separate proofs for changed pages so that a lookup can verify a log frame without reading the whole log.

## Read and finish safely

Use an optional SQLite virtual file system on a reader worker. A separate I/O worker can fetch data while SQLite waits in [`xRead`](https://sqlite.org/c3ref/io_methods.html), so the server can answer other requests. Report the committed length through `xFileSize`, decline memory mapping, and reject writes. Resolve every byte range against the pinned index, including reads that cross pages. Only a read past the committed end can return SQLite's zero-filled short read. Missing data inside the file must fail the query.

Use [S3 range requests](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-guidelines.html) for the pinned versions. Verify the partial response status, byte offsets, length, and authenticated digest before SQLite sees the bytes. Keep ciphertext in the disk cache and use the database key for the pinned generation. A wrong key, corrupt proof, or changed object must fail the read. A destination without versioned reads or a backup without a trusted root can use the full restore.

Share concurrent misses only within the same tenant, database, root, key version, and range. Give each tenant a byte quota within a node-wide cache limit. Eight 128 KiB reads would need 1 MiB of payload space per node before decoding and queue overhead. Bound the queue as well as the bytes, reserve capacity for foreground reads, and cancel retries at the caller's deadline. A scan can need the whole file, so a one-second goal applies to indexed lookups.

Keep the [full restore](../../packages/ts/src/core/backup/restore.ts) on a separate temporary path under an exclusive destination lock. Use the same pinned plan and verified bytes, check the full fingerprints, replay the log, and check the page count. Flush the completed file before renaming it and flush the parent directory after the rename. After a crash, discard incomplete files and verify any cached bytes again. Existing snapshot readers must finish on their pinned view. Only a complete local copy can take the normal restart, catch-up, and admission checks before it serves live traffic.

## Decision and acceptance test

The owner needs to approve the versioned index format, its trust and retention rules, and the explicit snapshot API. A partial copy would have no voting or acknowledgement rights. Giving one those rights would need a separate replication decision.

Measure the 95th percentile from request to first row with empty local caches against a regional store. Target one second for indexed lookups at both sizes. Record transferred bytes, requests, memory, full restore time, and the latency of concurrent live writes. Compare every result with an independent SQLite reader over a complete restore at the same capture. Repeat with key changes, truncation followed by growth, a missing range, a corrupt index, a primary change, concurrent deletion, and a crash on either side of publication. A failed read must never return a row from another capture or tenant.
