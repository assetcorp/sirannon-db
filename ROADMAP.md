# Roadmap

A language-agnostic specification in [`packages/spec`](packages/spec) defines Sirannon. It covers the driver contract, the core layer, the replication engine, the transports, the server, the client, device sync, and the error taxonomy. The TypeScript package is the reference implementation, but it has to follow the specification like every other implementation.

This roadmap sets out the features that Sirannon has today and the ones that we plan to build next. We update it as the work proceeds, which is why it has no dates. To propose or discuss an item, open an issue.

## Available now

- **Core engine.** Queries, transactions, connection pooling, change data capture, live queries, migrations, backups, hooks, metrics, and multi-tenant lifecycle management work inside your process on any supported SQLite driver. The better-sqlite3 and Expo drivers can encrypt a database and change its key while the database stays open. On Node.js, the better-sqlite3 driver can also restore an encrypted backup.
- **Server and client.** The server subpath serves any Sirannon instance over HTTP and WebSocket. The client SDK has the same API as the core. When its connection drops, the SDK reconnects and restores each subscription.
- **Registered operations.** By default, a server executes only the reads and writes that you register under a name, so it accepts no SQL from the network. Code generation produces typed client references from those registered operations. A live query also works over a registered read.
- **Primary-replica replication.** A single primary stamps each change with a Hybrid Logical Clock and groups the changes into checksummed batches. It then replicates those batches to read replicas over gRPC with mutual TLS. This replication path also includes conflict resolvers, first sync, read concerns, and write concerns.
- **Coordinator-backed failover.** An etcd coordinator holds each replication group's primary, its node sessions, and its in-sync set, and it promotes an in-sync copy automatically when the primary fails. The [replication guide](docs/replication.md#coordinator-backed-failover) covers how to set it up and run it.
- **Device sync.** The app on an end user's device works offline on a local Sirannon database, while Sirannon keeps that database in step with one server database in both directions through push, live pull, snapshot resync, and a migration handshake. The [device sync guide](docs/device-sync.md) covers how to turn it on and how to check each device's caller.
- **Time-to-live (TTL) for rows.** A migration can declare an expiry column on a table, and Sirannon then deletes each row once the time in that column has passed, so old sessions, one-time codes, and cached answers disappear without a scheduled job in your application. A row whose expiry value is empty stays. The [row expiry section](docs/core.md#row-expiry) of the core guide shows the setup.

## Planned

- **A second-language implementation.** The specification lists TypeScript, Go, Rust, and Python as targets. A second implementation is our headline item, since building one is how we show that the specification is portable across languages. Which language comes first is open, so we will compare each candidate's runtime footprint, concurrency model, and ecosystem before we choose.
- **Scaling beyond a single node's disk.** Each Sirannon node stores its data in one SQLite file on one machine. For a dataset larger than that machine's disk, you will therefore need a database such as Postgres today. How Sirannon will store data beyond one machine is an open question, with sharding and tiered storage among the routes that we are considering.

## How to get involved

Read [CONTRIBUTING.md](CONTRIBUTING.md) to set up the repository. Look for issues labelled `good first issue` when you want to make a first change. For a change to a wire format, a protocol, or a replication invariant, start from the specification in [`packages/spec`](packages/spec).
