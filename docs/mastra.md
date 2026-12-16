# Mastra storage

`@delali/sirannon-mastra` keeps every record that Mastra stores in a Sirannon database, so that an agent's threads, messages, working memory, and workflow snapshots outlast the process that wrote them. `SirannonStore` covers every storage domain that Mastra defines, which includes memory, workflows, scores, traces, datasets, and the editor's agents, prompt blocks, and skills.

The store supports only a database that Sirannon opens in the same Node.js process as Mastra. It refuses a database on a Sirannon server, because Mastra holds a transaction open from a read to a later write, and the Sirannon server runs each transaction within a single request.

```bash
pnpm add -E @delali/sirannon-mastra @delali/sirannon-db @mastra/core better-sqlite3
```

## Give Mastra a Sirannon database

```ts
import { mkdir } from 'node:fs/promises'
import { Sirannon } from '@delali/sirannon-db'
import { betterSqlite3 } from '@delali/sirannon-db/driver/better-sqlite3'
import { SirannonStore } from '@delali/sirannon-mastra'
import { Mastra } from '@mastra/core/mastra'

await mkdir('./data', { recursive: true })
const sirannon = new Sirannon({ driver: betterSqlite3() })
const database = await sirannon.open('assistant', './data/assistant.db')

export const mastra = new Mastra({
  storage: new SirannonStore({ id: 'assistant-storage', database }),
  agents: { assistant },
  workflows: { approvalFlow },
})
```

Sirannon creates the database file but not the folder that holds it, which is why the example creates `./data` first.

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

`SirannonStore` takes a writable `Database` that Sirannon opened in the same process. It throws a `TypeError` when you construct it with a `RemoteDatabase` from the client, with a read-only database, with a database that Sirannon opened at `:memory:` or at a URI with `mode=memory`, or with any other value. The store runs on Node.js, with the `better-sqlite3` or the `node` driver.

## Settings

| Setting | Default | Meaning |
| --- | --- | --- |
| `id` | Required | The store's identifier, which Mastra prints in its logs |
| `database` | Required | The writable embedded database that keeps the records |
| `disableInit` | `false` | Skip creating tables on first use, so that `init()` creates them when you call it |
| `retention` | Keep every row | The age, per domain and table, after which `prune()` deletes rows |
| `maxRetries` | `5` | The most tries that the store makes at one write, counting the first, when SQLite keeps reporting that the database is busy or locked, so `5` allows up to four retries. The constructor throws a `RangeError` for a value that is not a whole number of at least 1 |
| `initialBackoffMs` | `100` | The wait before the first retry, in milliseconds, which doubles with each retry |
| `storageIsolationKey` | The database's file path | The key that tells Mastra which database holds the Knowledge tables, which matters only when two stores open one file through different paths |

## Transactions and concurrent writers

Mastra updates some records by reading a row, changing it, and writing it back, for example when it merges a workflow step's result into the run's snapshot. The store runs each of those updates as one Sirannon transaction that holds the database's writer from the read to the commit, so a second update to the same run waits and then reads the first update's result. Two stores over one database, or two Mastra instances in one process, therefore keep every step result, and a statement that fails inside one of these updates rolls the whole update back. Reads that run alongside an open update see the database as it was before that update began.

Mastra's Knowledge domain nests its writes inside a transaction with named savepoints. The store opens each savepoint as a nested Sirannon transaction, so `RELEASE` keeps the savepoint's writes in the outer transaction, and `ROLLBACK TO` undoes only the writes made since the savepoint opened.

Mastra numbers some statement parameters, as in `?1` and `?2`. The store binds those parameters in the order that the statement uses them, so the statements behave the same on both drivers.

Sirannon sets the journal mode, the synchronous level, the page cache size, and the busy timeout of each connection from the `walMode`, `synchronous`, and `connectionSettings` options that you pass to `sirannon.open`. The store therefore skips the connection tuning statements that Mastra sends, such as `PRAGMA journal_mode = WAL`, `PRAGMA synchronous = NORMAL`, and `PRAGMA mmap_size`, so that a statement from Mastra can never change the durability that you chose.

## Closing

`store.close()` stops the store, and every later call through it fails with an error that says that the store is closed. The database stays open, because the Sirannon registry that opened it owns it, so close it with `await sirannon.close(id)` or `await sirannon.shutdown()`.
