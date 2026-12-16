# Browser and phone databases, and device sync

## A database on the device

- In the browser, open the database through the registry as on a server, with `new Sirannon({ driver: waSqlite() })` and `await sirannon.open(id, path)`. The `waSqlite()` driver's peer package is `wa-sqlite`.
- Under Vite, add `optimizeDeps: { exclude: ['wa-sqlite'] }` to `vite.config.ts`.
- On React Native with Expo, use the `expoSqlite()` driver, whose peer package is `expo-sqlite`.
- The browser and Expo drivers support neither backups nor extensions, so the server has to keep the durable copy.
- Build migrations with `migrationsFromFiles`, as [tenants.md](tenants.md) shows.

## Device sync

1. On the server, open the same database, and execute `db.watch(table)` for each synced table. Pass `acceptDeviceSync: true` and an `authenticate` hook to `createServer`. A 0.3.3 server has no such option, so it accepts device sync from every caller that it admits.
2. On the device, migrate, then execute `db.watch(table)` for each synced table before the app writes to it.
3. Create `new SyncController(db, { url, databaseId, tables, headers, webSocketProtocols })` from `@delali/sirannon-db/client`, and `await sync.start()`. On 0.3.3, `start()` throws `CONNECTION_ERROR` when the server is unreachable, so wrap it in a `try` there and call `start()` again later. Later releases resolve `start()` while the device is offline, and retry the connection automatically.
4. On a new device, `await sync.downloadSnapshot()` after `start()` resolves, because the live pull delivers only the changes that happen after the device connects.

Once sync has caught up, `await sync.status()` reports `pendingPushCount` as 0 and `lastError` as `null`.

- The controller never sends the server a write that the app makes before `db.watch` covers its table, yet `pendingPushCount` reports 0 for it.
- Each side applies a separate conflict resolver: the device uses `SyncControllerOptions.resolver`, and the server uses its execution target's `applyChanges`.
- Read the rows through `db.live`, which updates when the controller applies a pulled change.

Read `device-sync.md` and `device-sync-recovery.md` in the versioned documentation for snapshots and the migration handshake.
