# Memory and state for Mastra and LangGraph.js agents

Use these adapters when the app builds its agents with Mastra or with LangGraph.js. For an agent that the app builds without either framework, keep its memory in its database with the core API, as [tenants.md](tenants.md) describes.

| The agent is built with | Install | Pass |
| --- | --- | --- |
| Mastra | `@delali/sirannon-mastra` | `new SirannonStore({ id, database })` as `storage` to `new Mastra(...)` or to `new Memory(...)` |
| LangGraph.js | `@delali/sirannon-langgraph` | `new SirannonSaver(database)` as `checkpointer` to `graph.compile(...)` |

Install the adapter at an exact version, together with `@delali/sirannon-db` and the framework packages, for example `pnpm add -E @delali/sirannon-langgraph @delali/sirannon-db @langchain/langgraph @langchain/langgraph-checkpoint @langchain/core better-sqlite3`.

## Mastra

1. Open the database with `await sirannon.open(id, path)` on the `better-sqlite3` or `node` driver, or pass `client.database(id)` from a `SirannonClient` on the WebSocket transport, and give one `SirannonStore` per database to Mastra. The store creates its `mastra_` tables on first use.
2. An embedded database has to be a writable file, because the store throws a `TypeError` for a read-only or in-memory database. A server has to set `acceptSql: true`, so its `authenticate` hook has to refuse every caller that may not read and write that whole database. Over the HTTP transport, Mastra's transactional updates fail with `TRANSPORT_ERROR`, so keep the client's default WebSocket transport.
3. `store.close()` leaves the database open. Close it through the registry or the client.

## LangGraph.js

1. Pass the embedded `Database`, or `client.database(id)` from `SirannonClient`, to `new SirannonSaver(...)`. The saver creates `langgraph_checkpoints` and `langgraph_writes` on first use.
2. A server has to set `acceptSql: true` for the saver, so its `authenticate` hook has to refuse every caller that may not read and write that whole database. Read [server.md](server.md) first.
3. Every call needs `configurable.thread_id`. Give each conversation or job a separate thread identifier, and each tenant or agent a separate database when they must not see each other's state.

## Verify

Run the graph or the agent once, restart the process, and confirm that `graph.getState(config)` or `memory.recall({ threadId })` returns what the first run saved.
