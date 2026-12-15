# Mastra storage

`@delali/sirannon-mastra` keeps every record that Mastra stores in a Sirannon database, so that an agent's threads, messages, working memory, and workflow snapshots outlast the process that wrote them. `SirannonStore` covers every storage domain that Mastra defines, which includes memory, workflows, scores, traces, datasets, and the editor's agents, prompt blocks, and skills.

```bash
pnpm add -E @delali/sirannon-mastra @delali/sirannon-db @mastra/core better-sqlite3
```

## Give Mastra a Sirannon database

```ts
import { Sirannon } from '@delali/sirannon-db'
import { betterSqlite3 } from '@delali/sirannon-db/driver/better-sqlite3'
import { SirannonStore } from '@delali/sirannon-mastra'
import { Mastra } from '@mastra/core/mastra'

const sirannon = new Sirannon({ driver: betterSqlite3() })
const database = await sirannon.open('assistant', './data/assistant.db')

export const mastra = new Mastra({
  storage: new SirannonStore({ id: 'assistant-storage', database }),
  agents: { assistant },
  workflows: { approvalFlow },
})
```

An agent's memory takes the same store:

```ts
import { Agent } from '@mastra/core/agent'
import { Memory } from '@mastra/memory'

const assistant = new Agent({
  id: 'assistant',
  name: 'assistant',
  instructions: 'Answer in one short sentence.',
  model,
  memory: new Memory({ storage: new SirannonStore({ id: 'assistant-memory', database }) }),
})

await assistant.generate('Remember that the release notes go out with version 2.4.', {
  memory: { thread: 'release-planning', resource: 'user-42' },
})
```

The store creates Mastra's tables, which all start with `mastra_`, the first time that Mastra uses it, so the database needs no migration. When your deployment creates tables in a separate step, pass `disableInit: true` and call `await store.init()` from that step.

`SirannonStore` takes a writable `Database` that Sirannon opened in the same process, or a `RemoteDatabase` from the client, as the next section shows. It throws a `TypeError` for a read-only database, for a database that Sirannon opened at `:memory:` or at a URI with `mode=memory`, and for any other value. An embedded store runs on Node.js, with the `better-sqlite3` or the `node` driver.

## Use a database on a Sirannon server

```ts
import { SirannonClient } from '@delali/sirannon-db/client'
import { SirannonStore } from '@delali/sirannon-mastra'

const client = new SirannonClient('https://db.example.com', { headers: { authorization: `Bearer ${token}` } })
const storage = new SirannonStore({ id: 'assistant-storage', database: client.database('assistant') })
```

The store sends SQL statements, so the server has to set `acceptSql: true`, and its `authenticate` hook has to refuse each caller that may not read and write the whole database. Mastra runs some updates as interactive transactions, which hold the database's writer from a read to the commit, so the client has to use the WebSocket transport, which is its default. Over the HTTP transport, those updates fail with `TRANSPORT_ERROR`. The server rolls back an update that stays open past its `interactiveTransactions` limits, 5 seconds without a statement or 15 seconds in all by default, and the update then fails with `TRANSACTION_IDLE_TIMEOUT` or `TRANSACTION_TIMEOUT` and leaves none of its writes behind.

## Settings

| Setting | Default | Meaning |
| --- | --- | --- |
| `id` | Required | The store's identifier, which Mastra prints in its logs |
| `database` | Required | The writable embedded database, or the client's handle to a database on a server, that keeps the records |
| `disableInit` | `false` | Skip creating tables on first use, so that `init()` creates them when you call it |
| `retention` | Keep every row | The age, per domain and table, after which `prune()` deletes rows |
| `maxRetries` | `5` | How many times the store retries a write that fails because the database is busy |
| `initialBackoffMs` | `100` | The wait before the first retry, in milliseconds, which doubles with each retry |
| `storageIsolationKey` | The database's file path, or its identifier on a server | The key that tells Mastra which database holds the Knowledge tables, which matters only when two stores reach one database through different paths, or when two servers hold databases with the same identifier |

## Transactions and concurrent writers

Mastra updates some records by reading a row, changing it, and writing it back, for example when it merges a workflow step's result into the run's snapshot. The store runs each of those updates as one Sirannon transaction that holds the database's writer from the read to the commit, so a second update to the same run waits and then reads the first update's result. Two stores over one database, or two Mastra instances in one process, therefore keep every step result, and a statement that fails inside one of these updates rolls the whole update back. Reads that run alongside an open update see the database as it was before that update began.

Mastra's Knowledge domain nests its writes inside a transaction with named savepoints. The store opens each savepoint as a nested Sirannon transaction, so `RELEASE` keeps the savepoint's writes in the outer transaction, and `ROLLBACK TO` undoes only the writes made since the savepoint opened.

Mastra numbers some statement parameters, as in `?1` and `?2`. The store binds those parameters in the order that the statement uses them, so the statements behave the same on both drivers.

Sirannon sets the journal mode, the synchronous level, the page cache size, and the busy timeout of each connection from the `walMode`, `synchronous`, and `connectionSettings` options that you pass to `sirannon.open`. The store therefore skips the connection tuning statements that Mastra sends, such as `PRAGMA journal_mode = WAL`, `PRAGMA synchronous = NORMAL`, and `PRAGMA mmap_size`, so that a statement from Mastra can never change the durability that you chose.

## Closing

`store.close()` stops the store, and every later call through it fails with an error that says that the store is closed. The database stays open, because the Sirannon registry or client that opened it owns it, so close it with `await sirannon.close(id)`, `await sirannon.shutdown()`, or `client.close()`.
