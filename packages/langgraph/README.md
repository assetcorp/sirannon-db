# @delali/sirannon-langgraph

A LangGraph.js checkpoint saver that keeps each thread's checkpoints and pending writes in a [Sirannon](https://github.com/assetcorp/sirannon-db) database, embedded in your process or on a Sirannon server.

```bash
pnpm add -E @delali/sirannon-langgraph @delali/sirannon-db @langchain/langgraph @langchain/langgraph-checkpoint @langchain/core better-sqlite3
```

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

Pass `client.database(id)` from `@delali/sirannon-db/client` in place of the embedded database to keep the checkpoints on a Sirannon server that sets `acceptSql: true`, over either the WebSocket or the HTTP transport. The saver needs no change to the server, because it sends each write as one statement or one statement list. Read the [LangGraph.js checkpoints guide](https://github.com/assetcorp/sirannon-db/blob/main/docs/langgraph.md) for what the saver stores and how it fails.

Licensed under the Apache License, Version 2.0.
