# Serving Sirannon

## 1. Ask the user to install the server's peer package

The server needs uWebSockets.js, which its author publishes only on GitHub. Read the `uWebSockets.js` entry under `devDependencies` in `node_modules/@delali/sirannon-db/package.json`, because it names the GitHub source for the installed release. Ask the user to install that source at an exact version with the project's package manager, such as `pnpm add -E uWebSockets.js@<that entry>`, and wait until they confirm the install before you write the server. Ignore the packages with similar names on npm. When the package is missing, `server.listen()` throws `SERVER_DEPENDENCY_MISSING`, while on 0.3.3 the import itself fails.

## 2. Write the server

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

When each tenant has a separate database, put the tenants' `reads` and `writes` in `sharedOperations`, because the server serves that set on every database, including one that the registry opens after the server starts. `operations` maps one database identifier to operations for that database alone, and the server looks a name up there before it looks in `sharedOperations`. A 0.3.3 server has no `sharedOperations`, so on that release, build `operations` with one entry per tenant identifier and restart the server whenever a tenant joins. Take the shape of each operation from `ReadOperation` and `WriteOperation` in the installed types, and read `registered-operations.md` in the versioned documentation.

## 3. Keep it safe

- Refuse every caller in `authenticate` that may not use `ctx.databaseId`. Each tenant has a separate database, so this check is the tenant boundary, and it covers every HTTP route and every WebSocket upgrade.
- Fill every owner or tenant argument through `fromIdentity`, so that a caller who sends it receives `ARGUMENT_NOT_ALLOWED`.
- Leave `acceptSql` off, which is the default, unless every caller that `authenticate` admits may execute any statement. Give callers live results through `db.live` on a registered read.
- To stream a table's changes with `acceptSql` off, register an `onBeforeSubscribe` hook that refuses each table the caller may not read in full. A 0.3.3 server streams every table without the hook, so register it there too.
- List the app's origins in `cors.origin`, since `cors: true` admits every origin.
- Keep the default bind of `127.0.0.1` on port 9876, and put a TLS-terminating proxy in front before anything outside the machine connects.
- `acceptDeviceSync` and `acceptBackupRestore` each need an `authenticate` hook, and the constructor throws without one.

## 4. Call it

From JavaScript or TypeScript, use `SirannonClient` from `@delali/sirannon-db/client` with references that `sirannon-codegen` generates:

```bash
pnpm exec sirannon-codegen --registry ./src/operations.ts --out ./src/generated/operations.ts
```

Keep the registry in a module with no side effects, because the command imports it, and export the shared set from it as `sharedOperations`. A `.ts` registry needs Node.js 24, or a loader such as `tsx` on older releases.

In a browser, pass a short-lived ticket in `webSocketProtocols`, built with `toSubprotocolCredential(prefix, ticket)`, and read it in `authenticate` with `readSubprotocolCredential(ctx, prefix)`. A browser client with `headers` alone throws `INVALID_ARGUMENT`, because a browser sends no header on a WebSocket handshake.

From any other language, call the routes directly with the caller's credentials:

```http
POST /db/acme/query/listNotes
Authorization: Bearer <token>
Content-Type: application/json

{"args": {}}
```

A read answers `{"rows": [...]}`, and `POST /db/{id}/execute/{name}` answers `{"results": [{"changes": 1, "lastInsertRowId": 1}]}`. Read `value-encoding.md` in the versioned documentation before you send or read 64-bit integers or BLOBs, and `server.md` there for the WebSocket messages.
