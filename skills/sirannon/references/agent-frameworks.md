# Memory and state for Mastra and LangGraph.js agents

Use these adapters when the app builds its agents with Mastra or with LangGraph.js. For an agent that the app builds without either framework, keep its memory in its database with the core API, as [tenants.md](tenants.md) describes.

| The agent is built with | Adapter package | Pass |
| --- | --- | --- |
| Mastra | `@delali/sirannon-mastra` | `new SirannonStore({ id, database })` as `storage` to `new Mastra(...)` or to `new Memory(...)` |
| LangGraph.js | `@delali/sirannon-langgraph` | `new SirannonSaver(database)` as `checkpointer` to `graph.compile(...)` |

Each adapter package declares `@delali/sirannon-db` and the framework's core packages as peer dependencies. Create the folder that holds an embedded database file in code before `sirannon.open`, because Sirannon creates the file but not the folder.

## Mastra

1. Open the database with `await sirannon.open(id, path)` on the `better-sqlite3` or `node` driver, and give one `SirannonStore` per database to Mastra. The store creates its `mastra_` tables on first use.
2. `SirannonStore` supports only a writable database that Sirannon opened in the same process. It throws a `TypeError` for a read-only database and for a `RemoteDatabase`, so an app that keeps its other data on a Sirannon server has to keep Mastra's records in an embedded database.
3. `store.close()` leaves the database open, so close the database through the registry.

## LangGraph.js

1. Pass the embedded `Database`, or `client.database(id)` from `SirannonClient` over either transport, to `new SirannonSaver(...)`. The saver creates `langgraph_checkpoints` and `langgraph_writes` on first use.
2. Set `acceptSql: true` on the server for the saver, and make the server's `authenticate` hook refuse every caller that may not read and write that whole database, because `acceptSql` lets a caller execute any statement. Read [server.md](server.md) first.
3. Give every graph invocation a `configurable.thread_id`, because `getTuple`, `put`, and `putWrites` fail without one, while `list` returns checkpoints from every thread when the caller passes no thread identifier. Give each conversation or job a separate thread identifier, and give each tenant or agent a separate database when they must not see each other's state.

## Correct behaviour

After a restart of the process, `graph.getState(config)` or `memory.recall({ threadId })` returns the state that the agent saved before the restart.
