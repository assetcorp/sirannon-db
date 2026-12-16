# Migrations and a database per tenant

## Migrations

1. On Node.js, keep migrations as files named `<version>_<name>.up.sql` and `<version>_<name>.down.sql`, and load them with `loadMigrations(dir)` from `@delali/sirannon-db/file-migrations`. The loader skips every file whose name follows another pattern.
2. In a browser or Expo bundle, which has no `node:fs`, build them with `migrationsFromFiles` from the core package. Under Vite, pass it `import.meta.glob('./migrations/*.sql', { query: '?raw', import: 'default', eager: true })`.
3. Pass the set to the registry as `new Sirannon({ driver, migrations })`, so that Sirannon applies it to every writable database as that database opens. Call `db.migrate(migrations)` only for a database that needs a set other than the registry's.
4. Read the applied migrations with `await db.appliedMigrations()`.

## A database per tenant, user, or AI agent

Give each tenant a separate file, and let the registry open it on first use:

```ts
const sirannon = new Sirannon({
  driver: betterSqlite3(),
  migrations,
  lifecycle: {
    autoOpen: { resolver: createTenantResolver({ basePath: './data/tenants' }) },
    idleTimeout: 300_000,
    maxOpen: 500,
  },
})

const db = await sirannon.resolve(tenantId)
if (!db) throw new Error(`Unknown tenant '${tenantId}'`)
```

- `resolve` returns `undefined` for an identifier outside `[a-z0-9][a-z0-9_-]*` or one whose file name, `.db` included, is longer than 255 characters, so check its result. On 0.3.3, which also accepts capital letters, build identifiers from lowercase letters anyway, because a file system that ignores case, such as the macOS and Windows defaults, opens the same file for `Acme` and `acme`.
- When the ID that identifies a tenant in another system contains capital letters, give each tenant a separate lowercase ID, such as a random UUID in lowercase, and store it against the other ID. `Acme` and `acme` both lowercase to `acme`, so lowercasing the other ID can put two tenants of that system in one database.
- Create `basePath` before the first `resolve`, because `open` refuses a missing directory.
- `idleTimeout` and `maxOpen` default to off. When the registry holds `maxOpen` databases and can close none of them, `resolve` throws `MaxDatabasesError`.
- For AI agents, build the identifier from the boundary that you want to keep, and put the length of the first part in front, as in `${customerId.length}_${customerId}_${agentId}`. With a plain `${customerId}-${agentId}`, customer `a-b` with agent `c` and customer `a` with agent `b-c` both map to `a-b-c`, so the registry will open one database for the two of them.
- To delete a tenant, call `await sirannon.close(id)`, then delete its file together with any `-wal` and `-shm` files beside it.
