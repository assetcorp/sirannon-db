# Serving Sirannon

## 1. Write the server

```ts
import { mkdirSync } from 'node:fs'
import { createTenantResolver, readBearerToken, RequestDeniedError, Sirannon } from '@delali/sirannon-db'
import { betterSqlite3 } from '@delali/sirannon-db/driver/better-sqlite3'
import { createServer } from '@delali/sirannon-db/server'

mkdirSync('./data/tenants', { recursive: true })

const sirannon = new Sirannon({
  driver: betterSqlite3(),
  migrations,
  lifecycle: { autoOpen: { resolver: createTenantResolver({ basePath: './data/tenants' }) } },
})

const server = createServer<{ tenant: string }>(sirannon, {
  cors: { origin: ['https://app.example.com'] },
  authenticate: ctx => {
    const identity = verifyToken(readBearerToken(ctx))
    if (!identity || identity.tenant !== ctx.databaseId) throw new RequestDeniedError(403, 'FORBIDDEN', 'Not your database')
    return identity
  },
  sharedOperations,
})

await server.listen()
```

When each tenant has a separate database, put the tenants' `reads` and `writes` in `sharedOperations`, because the server serves that set on every database, including one that the registry opens after the server starts. `operations` maps one database identifier to operations for that database alone, which the server searches for a name before it searches `sharedOperations`. A 0.3.3 server has no `sharedOperations`, so on that release the app has to list one entry per tenant identifier in `operations`. A tenant who joins later has no operations on that server until the server restarts with an entry for that tenant. Take the shape of each operation from `ReadOperation` and `WriteOperation` in the types of the version in use, and read `registered-operations.md` in the versioned documentation.

## 2. Keep it safe

- In `authenticate`, admit only the callers that may use `ctx.databaseId`, and throw for every other caller. Each tenant has a separate database, so this check enforces the tenant boundary on every HTTP route and every WebSocket upgrade.
- Fill every owner or tenant argument through `fromIdentity`, so that a caller who sends that argument receives `ARGUMENT_NOT_ALLOWED`.
- Leave `acceptSql` off, which is the default, unless every caller that `authenticate` admits may execute any statement. Give callers live results through `db.live` on a registered read.
- To stream a table's changes with `acceptSql` off, register an `onBeforeSubscribe` hook that refuses each table that the caller may not read in full. A 0.3.3 server streams every table without the hook, so register it there too.
- List the app's origins in `cors.origin`, since `cors: true` admits every origin.
- Keep the default bind of `127.0.0.1` on port 9876, and put a TLS-terminating proxy in front of the server before anything outside the machine connects.
- The server constructor throws when `acceptDeviceSync` or `acceptBackupRestore` is set without an `authenticate` hook.

## 3. Call it

From JavaScript or TypeScript, use `SirannonClient` from `@delali/sirannon-db/client` with typed references to the registered operations. The `sirannon-codegen` binary in `@delali/sirannon-db` imports the module that holds the server's operations registry, and from it writes a module with a typed reference for each read and write. The same binary can write references for the Python and Go clients, with the options that `code-generation.md` in the versioned documentation lists.

Keep the registry in a module with no side effects, because the generator imports it. Export the shared set from that module as `sharedOperations`, which is the export that the generator reads by default. The generator loads a `.ts` registry on a Node.js release that strips types, such as Node.js 24, and needs a loader such as `tsx` on older releases.

In a browser, pass a short-lived ticket in `webSocketProtocols`, built with `toSubprotocolCredential(prefix, ticket)`, so that `authenticate` can read it with `readSubprotocolCredential(ctx, prefix)`. A browser client with `headers` alone throws `INVALID_ARGUMENT`, because a browser cannot set custom headers on a WebSocket handshake.

From any other language, call the routes directly with the caller's credentials:

```http
POST /db/acme/query/listNotes
Authorization: Bearer <token>
Content-Type: application/json

{"args": {}}
```

A read returns `{"rows": [...]}`, while `POST /db/{id}/execute/{name}` returns `{"results": [{"changes": 1, "lastInsertRowId": 1}]}`. Read `value-encoding.md` in the versioned documentation before you send or read 64-bit integers or BLOBs, and `server.md` there for the WebSocket messages.
