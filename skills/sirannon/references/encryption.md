# Encrypt a Sirannon database

Read the declarations of the Sirannon release that the project uses before you add encryption, because that release's API can differ from the repository documentation.

## Choose a supported driver

Sirannon encrypts databases through the better-sqlite3 driver on Node.js and the Expo driver on React Native. The Node built-in, Bun, and wa-sqlite drivers refuse a database that has an encryption key.

On Node.js, the better-sqlite3 driver encrypts through the `@delali/sirannon-sqlite` peer package, which contains a build of better-sqlite3 against SQLite3 Multiple Ciphers. Each release of `@delali/sirannon-db` lists the version of `@delali/sirannon-sqlite` that it accepts in its `peerDependencies`. Releases before 0.4.0 have no `encryption` option in their declarations, so tell the user when the project depends on one of them.

Enable encryption on the driver:

```ts
import { mkdir, readFile } from 'node:fs/promises'
import { Sirannon } from '@delali/sirannon-db'
import { betterSqlite3 } from '@delali/sirannon-db/driver/better-sqlite3'

const loadKey = async () => new Uint8Array(await readFile('/run/secrets/app-database-key'))

await mkdir('./data', { recursive: true })
const sirannon = new Sirannon({ driver: betterSqlite3({ encryption: true }) })
const db = await sirannon.open('app', './data/app.db', {
  encryption: { key: async () => ({ key: await loadKey(), id: 'app-key-1' }) },
})
```

The key function returns 32 raw bytes. Store those bytes in a key service, a system keychain, or a secret file whose permissions restrict access to the application's operating-system account. Return an identifier with the key so that encryption status and backup records show which key opens them.

## Change a key

Call `changeEncryption` with a new key function to encrypt a plaintext database or replace its current key:

```ts
await db.changeEncryption({ key: loadNewKey })
```

Pass `null` when the user wants to store the database as plaintext:

```ts
await db.changeEncryption({ key: null })
```

Keep the current and target keys available until the key change finishes. If the process stops near the file replacement, the next open can require either key to finish recovery without losing a committed write.

## Restore an encrypted backup

Enable encryption on the restore driver, and return the key that the selected backup chain records:

```ts
import { mkdir } from 'node:fs/promises'
import { restoreBackup } from '@delali/sirannon-db/backup'

await mkdir('./data', { recursive: true })
await restoreBackup({
  destination,
  driver: betterSqlite3({ encryption: true }),
  destPath: './data/restored.db',
  encryption: { key: loadKey },
})
```

Retain the key for every backup chain that the application keeps. A key change starts a new chain with a full copy under the target key.

## Expose a key change through the server

Keep the change route closed unless the user asks for remote key management. When the user asks for it, set `acceptEncryptionChange`, and use `authenticate` to authorise the operator for the requested database. Resolve a `keyRef` inside the server through `encryptionKeys`, so that the client sends only the `keyRef` over the route.

## Configure Expo

The Expo driver encrypts through the SQLCipher build that `expo-sqlite` includes when the app config turns on its `useSQLCipher` plugin option, an option that takes effect in the next native build of the app. Without SQLCipher, an open with a key fails with `ENCRYPTION_UNSUPPORTED`, whose message states the `expo-sqlite` version that it needs. `changeEncryption` on Expo uses the `expo-file-system` peer package, so when that package is absent, the call fails with `ENCRYPTION_UNSUPPORTED` before it writes any file. Once an app has called `changeEncryption`, the app has to include `expo-file-system` in every later build, because the open that recovers an interrupted key change reads the files beside the database through it.
