# @delali/sirannon-mastra

A Mastra storage adapter that keeps every record Mastra stores, including threads, messages, resources, and workflow snapshots, in a [Sirannon](https://github.com/assetcorp/sirannon-db) database embedded in your Node.js process.

```bash
pnpm add -E @delali/sirannon-mastra @delali/sirannon-db @mastra/core better-sqlite3
```

```ts
import { mkdir } from 'node:fs/promises'
import { Sirannon } from '@delali/sirannon-db'
import { betterSqlite3 } from '@delali/sirannon-db/driver/better-sqlite3'
import { SirannonStore } from '@delali/sirannon-mastra'
import { Mastra } from '@mastra/core/mastra'

await mkdir('./data', { recursive: true })
const sirannon = new Sirannon({ driver: betterSqlite3() })
const database = await sirannon.open('assistant', './data/assistant.db')

export const mastra = new Mastra({
  storage: new SirannonStore({ id: 'assistant-storage', database }),
})
```

The store supports only an embedded database, so it throws a `TypeError` for a `RemoteDatabase` from the Sirannon client. It creates its tables on first use. Sirannon creates the database file but not the folder that holds it, which is why the example creates `./data` first. Read the [Mastra storage guide](https://github.com/assetcorp/sirannon-db/blob/main/docs/mastra.md) for agent memory, the settings, and how concurrent writers behave.

Licensed under the Apache License, Version 2.0.
