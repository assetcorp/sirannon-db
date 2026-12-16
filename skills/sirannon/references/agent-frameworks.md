# Memory and state for Mastra and LangGraph.js agents

Use these adapters when the app builds its agents with Mastra or with LangGraph.js. For an agent that the app builds without either framework, keep its memory in its database with the core API, as [tenants.md](tenants.md) describes.

| The agent is built with | Install | Pass |
| --- | --- | --- |
| Mastra | `@delali/sirannon-mastra` | `new SirannonStore({ id, database })` as `storage` to `new Mastra(...)` or to `new Memory(...)` |
| LangGraph.js | `@delali/sirannon-langgraph` | `new SirannonSaver(database)` as `checkpointer` to `graph.compile(...)` |

Install the adapter at an exact version, together with `@delali/sirannon-db` and the framework packages, for example `pnpm add -E @delali/sirannon-langgraph @delali/sirannon-db @langchain/langgraph @langchain/langgraph-checkpoint @langchain/core better-sqlite3`. Create the folder that holds an embedded database file before `sirannon.open`, because Sirannon creates the file but not the folder.

## Mastra

1. Open the database with `await sirannon.open(id, path)` on the `better-sqlite3` or `node` driver, and give one `SirannonStore` per database to Mastra. The store creates its `mastra_` tables on first use.
2. `SirannonStore` supports only a writable database that Sirannon opened in the same process. It throws a `TypeError` for a read-only database and for a `RemoteDatabase`, so an app that keeps its other data on a Sirannon server keeps Mastra's records in an embedded database.
3. `store.close()` leaves the database open. Close it through the registry.

## LangGraph.js

1. Pass the embedded `Database`, or `client.database(id)` from `SirannonClient` over either transport, to `new SirannonSaver(...)`. The saver creates `langgraph_checkpoints` and `langgraph_writes` on first use.
2. A server has to set `acceptSql: true` for the saver, so its `authenticate` hook has to refuse every caller that may not read and write that whole database. Read [server.md](server.md) first.
3. Every graph run needs `configurable.thread_id`, because `getTuple`, `put`, and `putWrites` fail without one, while `list` returns checkpoints from every thread when the config holds none. Give each conversation or job a separate thread identifier, and each tenant or agent a separate database when they must not see each other's state.

## Verify

Run the graph or the agent once, restart the process, and confirm that `graph.getState(config)` or `memory.recall({ threadId })` returns what the first run saved.
