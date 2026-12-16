# LangGraph.js checkpoints

`@delali/sirannon-langgraph` keeps a LangGraph.js graph's checkpoints in a Sirannon database, so that a thread that a graph paused at an interrupt, or that a process restart cut short, can carry on from its last saved step. The saver works with a database that Sirannon opens in your process and with a database on a Sirannon server that your process reaches through the client.

```bash
pnpm add -E @delali/sirannon-langgraph @delali/sirannon-db @langchain/langgraph @langchain/langgraph-checkpoint @langchain/core better-sqlite3
```

## Use an embedded database

```ts
import { mkdir } from 'node:fs/promises'
import { Sirannon } from '@delali/sirannon-db'
import { betterSqlite3 } from '@delali/sirannon-db/driver/better-sqlite3'
import { SirannonSaver } from '@delali/sirannon-langgraph'

await mkdir('./data', { recursive: true })
const sirannon = new Sirannon({ driver: betterSqlite3() })
const database = await sirannon.open('support-agent', './data/support-agent.db')

const graph = workflow.compile({ checkpointer: new SirannonSaver(database) })
await graph.invoke(input, { configurable: { thread_id: 'ticket-4121' } })
```

Sirannon creates the database file but not the folder that holds it, which is why the example creates `./data` first.

The saver creates the `langgraph_checkpoints` and `langgraph_writes` tables the first time that LangGraph calls it, so the database needs no migration. Call `await saver.setup()` when you want the tables to exist before the first run, for example in a deployment step. When each agent or customer has a separate database, which the [multi-tenant lifecycle](core.md) can open on demand, give each database a separate saver.

The saver needs a database file, so it throws a `TypeError` for an embedded database that Sirannon opened at `:memory:` or at a URI with `mode=memory`.

## Use a database on a Sirannon server

```ts
import { SirannonClient } from '@delali/sirannon-db/client'
import { SirannonSaver } from '@delali/sirannon-langgraph'

const client = new SirannonClient('https://db.example.com', { headers: { authorization: `Bearer ${token}` } })
const graph = workflow.compile({ checkpointer: new SirannonSaver(client.database('support-agent')) })
```

The saver sends SQL statements, so the server has to set `acceptSql: true`. Every caller that the server's `authenticate` hook admits can then execute any statement on that database, which is why the hook has to refuse each caller that may not read and write the whole database. A server that leaves `acceptSql` off refuses the saver's first call with the server's SQL refusal, and the saver creates no table. The client sends checkpoint bytes as BLOB values, and both the WebSocket and the HTTP transports return them byte for byte.

## What the saver stores

Each checkpoint is a row in `langgraph_checkpoints`, keyed by `thread_id`, `checkpoint_ns`, and `checkpoint_id`, with the parent checkpoint's identifier, the serializer's type name, and the serialized checkpoint and metadata in BLOB columns. Each pending write is a row in `langgraph_writes`, keyed by the checkpoint, the task identifier, and the write's position, with the task path, the channel, and the serialized value.

| Call | What the saver does |
| --- | --- |
| `put` | Saves the checkpoint and its metadata in one statement, and replaces a checkpoint with the same identifier |
| `putWrites` | Saves every write of the call in one transaction, so a refused statement leaves none of the call's rows |
| `getTuple` | Returns the checkpoint that `checkpoint_id` names, or the thread's latest checkpoint when `checkpoint_id` is missing or empty, with its pending writes in the order that LangGraph replays them |
| `list` | Yields checkpoints newest first, reading 100 rows at a time, so a caller that stops early reads no further pages |
| `deleteThread` | Deletes the thread's checkpoints and writes in one transaction |

When every write of a call goes to one of LangGraph's special channels, such as an error or an interrupt, the call replaces the task's earlier writes at those positions. Otherwise each position keeps the first value that the task saved there. When two calls for one task write different numbers of positions, the stored positions can therefore come from different calls: after a call with three writes and then a call with five, positions 0 to 2 hold the first call's values and positions 3 and 4 hold the second call's values.

`list` takes `limit`, `before`, and `filter`. A filter yields only the checkpoints whose metadata holds each key that you list with a value whose JSON matches, and the saver compares the values in your process, so a filter works with any serializer. Leave `thread_id` or `checkpoint_ns` out of the config to list across every thread or every namespace. A `limit` that is not a non-negative whole number fails with a `RangeError`.

## Serializers

The saver uses LangGraph's JSON serializer unless you pass another one as the second argument:

```ts
import { JsonPlusSerializer } from '@langchain/langgraph-checkpoint'

const saver = new SirannonSaver(database, new JsonPlusSerializer())
```

The checkpoint and its metadata have to serialize to the same type name, because the saver stores one type for both, and `put` fails when they differ.

## Errors

A `getTuple`, `put`, or `putWrites` call whose config holds no `configurable.thread_id` fails and names the missing key, and so does a `putWrites` call with no `configurable.checkpoint_id`. A configurable value that is neither a string nor a number fails with a `TypeError`. When a stored checkpoint, its metadata, or one of its writes holds bytes that the serializer cannot read, the call fails with an error that names the checkpoint, its thread, and its namespace, and the error's `cause` holds the serializer's error. Every other thread stays readable. Errors from the database itself, such as a `SirannonError` or a client `RemoteError`, reach the caller unchanged.
