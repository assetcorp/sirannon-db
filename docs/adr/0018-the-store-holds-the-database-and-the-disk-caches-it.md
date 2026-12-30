# The object store holds the whole database, and the disk holds the pages in use

A server that hosts many databases needs disk for all of them, although a request can need only a few pages of one database. Sirannon therefore offers a mode, off by default, in which an object store holds every database in full. The disk then holds the pages in use together with the writes that the store lacks.

## Why this over the alternatives

- **Confirming each write in the store.** Every commit then waits for a request to the store, and an outage of the store stops all writes. The mode offers this as an option, while the default confirms a write on disk.
- **Restoring a whole database on its first request.** The wait grows with the size of the database, although a lookup needs only a few pages.
- **Uploading the write-ahead log and replaying it.** A reader has to find each page across many log files, whereas an index with the location of every page answers that with a few small reads.
- **Replacing one index object in place.** A late request can overwrite a newer index. Each upload therefore takes the next number through a create-only write, which Amazon S3, Google Cloud Storage, Azure Blob Storage, and Cloudflare R2 support.
- **A patch to SQLite's query code that requests pages ahead.** Every database that uses Sirannon's SQLite build then executes the patched code, including databases without this mode, so a defect in it can damage all of them.
- **A separate set of pages for each server of a group.** That multiplies the storage and the uploads by the number of servers. Because page replication gives every server the same page bytes, one set can serve the group.

## Decision

- The caller supplies the store through the backup destination interface, with two more operations that read a byte range and delete a piece. Sirannon includes no storage client.
- Uploads never change an object. A root describes one committed state, and its index holds the location and the digest of every page.
- In a replication group, only the primary uploads, and it uploads only the writes that the in-sync set confirms. A former primary therefore cannot publish a write that the group can undo.
- A voter with absent pages can confirm writes and become primary while its disk holds every write that the store lacks.
- A page leaves the disk only once the store holds that version. A cache limit for each database keeps one database's scan from removing the pages of the others.
- SQLite requests one page at a time, so the code that fetches pages finds the next pages of an index lookup or a scan and fetches them in parallel. A wrong guess costs a request and cannot change a result, because SQLite reads every row from a verified page and its query code is unchanged.
- The code that fetches pages keeps a tree's interior pages on disk longest, because every lookup needs them and they are a small share of a database.
- Queries in this mode execute on worker threads, because SQLite's page reads block the thread that calls them.
- A patch to SQLite's checkpoint changes it for stored files only. While a long read limits a checkpoint, stock SQLite leaves out any page with a later version in the log, so the file can mix two commits. An upload that reads such a file can store a damaged database. The patched checkpoint copies the newest version of each page up to the commit that it can reach, so the file equals one commit after every checkpoint.
- Another process on the same machine can open a stored database read-only, so that a heavy query uses a separate process. The owner counts its removals in the file that lists the pages on disk. A reader checks that count after each page that it reads, and reads the page again when the count differs.
- The mode is a setting of each node, and the coordinator holds no record of it. The nodes of a group tell each other the name that they use in the store, so one node can enter or leave the mode while the others keep serving.
- A node that opens a stored group again can find that the store lacks pieces of its older state. That node deletes its local files and joins the group again from the newest root.

## Cost

The first query of a database with no page on disk waits for several requests to the store, one after another. A single server that loses its disk loses the writes that wait for upload. All servers of a group depend on the same objects, so the loss of the store's data damages every copy, and only a backup in a separate place protects against it. The mode needs Sirannon's SQLite build and a file system that can free a range of a file, so the browser, Expo, Bun, and `node:sqlite` drivers do not offer it.

## References

- Amazon S3 conditional writes: <https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html>
- Google Cloud Storage preconditions: <https://docs.cloud.google.com/storage/docs/request-preconditions>
- Azure Blob Storage conditional headers: <https://learn.microsoft.com/en-us/rest/api/storageservices/specifying-conditional-headers-for-blob-service-operations>
- Cloudflare R2's S3 interface: <https://developers.cloudflare.com/r2/api/s3/api/>
- SQLite's file methods: <https://sqlite.org/c3ref/io_methods.html>
