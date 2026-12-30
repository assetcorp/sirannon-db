import { randomBytes } from 'node:crypto'
import { existsSync } from 'node:fs'
import { join } from 'node:path'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { SirannonClient } from '../../../client/index.js'
import type { Sirannon } from '../../../core/sirannon.js'
import type { StorageOptions } from '../../../core/storage/types.js'
import { betterSqlite3 } from '../../../drivers/better-sqlite3/index.js'
import { readFromPieces } from '../../helpers/independent-piece-reader.js'
import { type MemoryPageStore, memoryPageStore, STORE_FAILURE } from '../../helpers/page-stores.js'
import { builtSirannonSqliteBindingPath } from '../../helpers/sirannon-sqlite.js'
import {
  errorCodeOf,
  postJson,
  RawSocket,
  releaseServedRegistries,
  type ServedRegistry,
  scratchDirectory,
  serveRegistry,
  trackedRegistry,
} from '../lib/served-registry.js'

const binding = builtSirannonSqliteBindingPath()
const KEY = randomBytes(32)
const ORDERS = 3000
const COUNT_NOTES = 'SELECT count(note) AS orders FROM orders'
const noteOf = (id: number) => `order ${id} ${'x'.repeat((id * 37) % 600)}`

describe.skipIf(binding === null)('stored databases behind a server', () => {
  let store: MemoryPageStore
  let directory = ''

  beforeEach(() => {
    store = memoryPageStore()
    directory = scratchDirectory('stored-databases')
  })

  afterEach(async () => {
    store.outage = false
    await releaseServedRegistries()
  })

  function registryOn(disk: string, storage: Partial<StorageOptions> = {}): Sirannon {
    const driver = betterSqlite3({ objectStorage: true, encryption: true, sqliteBindingPath: binding ?? undefined })
    return trackedRegistry({
      driver,
      lifecycle: {
        autoOpen: {
          resolver: id => ({
            path: join(directory, `${disk}-${id}.db`),
            options: {
              encryption: { key: () => Uint8Array.from(KEY) },
              storage: { store, name: `shops/${id}`, cacheBytes: 1024 * 1024, uploadIntervalMs: 50, ...storage },
            },
          }),
        },
      },
    })
  }

  async function seedShops(shops: readonly string[]): Promise<void> {
    const registry = registryOn('first')
    for (const shop of shops) {
      const db = await registry.resolve(shop)
      if (!db) throw new Error(`The registry holds no shop '${shop}'`)
      await db.execute('CREATE TABLE orders (id INTEGER PRIMARY KEY, note TEXT NOT NULL)')
      await db.transaction(async tx => {
        for (let id = 1; id <= ORDERS; id++) await tx.execute('INSERT INTO orders VALUES (?, ?)', [id, noteOf(id)])
      })
    }
    await registry.shutdown()
  }

  function expectNoSecret(text: string): void {
    for (const secret of [directory, STORE_FAILURE, '10.20.30.40', 'shops/']) expect(text).not.toContain(secret)
  }

  async function failuresOf(served: ServedRegistry, shop: string, action: 'query' | 'execute', sql: string) {
    const http = await postJson(served.base, `/db/${shop}/${action}`, { sql })
    const socket = await RawSocket.open(`${served.wsBase}/db/${shop}`)
    const message = await socket.request({ id: 'failing', type: action, sql })
    expectNoSecret(http.text)
    expectNoSecret(JSON.stringify(message))
    return { status: http.status, http: errorCodeOf(http.body), socket: message.error?.code }
  }

  it('answers the first request of each customer on an empty disk with few bytes from the store', async () => {
    const shops = ['lagos', 'accra', 'nairobi', 'cairo', 'tunis', 'dakar']
    await seedShops(shops)
    const stored = shops.map(shop =>
      [...store.piecesOf(`shops/${shop}`).values()].reduce((sum, p) => sum + p.length, 0),
    )
    const served = await serveRegistry(registryOn('second'), { acceptSql: true })
    store.traffic.bytesRead = 0
    const answers = await Promise.all(
      shops.flatMap(shop =>
        [7, 1500, 2999].map(id =>
          postJson(served.base, `/db/${shop}/query`, { sql: 'SELECT note FROM orders WHERE id = ?', params: [id] }),
        ),
      ),
    )
    expect(answers.map(({ status }) => status)).toEqual(answers.map(() => 200))
    expect(answers.map(({ text }) => text)).toEqual(
      shops.flatMap(() => [7, 1500, 2999].map(id => expect.stringContaining(noteOf(id)))),
    )
    expect(store.traffic.bytesRead).toBeLessThan(stored.reduce((sum, bytes) => sum + bytes, 0) / 3)

    const client = new SirannonClient(served.base, { transport: 'websocket' })
    try {
      const remote = client.database('lagos')
      await remote.execute('INSERT INTO orders VALUES (?, ?)', [ORDERS + 1, noteOf(ORDERS + 1)])
      expect(await remote.query(COUNT_NOTES)).toEqual([{ orders: ORDERS + 1 }])
    } finally {
      client.close()
    }
    await served.sirannon.shutdown()
    expect(readFromPieces(store.piecesOf('shops/lagos'), KEY, COUNT_NOTES)).toEqual([{ orders: ORDERS + 1 }])
    expect(readFromPieces(store.piecesOf('shops/accra'), KEY, COUNT_NOTES)).toEqual([{ orders: ORDERS }])
  }, 60_000)

  it('answers 503 during an outage and at the limit of waiting writes, without a path or a store address', async () => {
    await seedShops(['lagos'])
    const registry = registryOn('second', { maxPendingBytes: 1024 * 1024 })
    const served = await serveRegistry(registry, { acceptSql: true })
    const point = { sql: 'SELECT note FROM orders WHERE id = 3000' }
    expect((await postJson(served.base, '/db/lagos/query', point)).status).toBe(200)
    await postJson(served.base, '/db/lagos/execute', { sql: 'CREATE TABLE drafts (note BLOB)' })

    store.outage = true
    expect(await failuresOf(served, 'lagos', 'query', COUNT_NOTES)).toEqual({
      status: 503,
      http: 'STORAGE_UNAVAILABLE',
      socket: 'STORAGE_UNAVAILABLE',
    })
    expect((await postJson(served.base, '/db/lagos/query', point)).status).toBe(200)
    const cold = await postJson(served.base, '/db/accra/query', { sql: 'SELECT 1' })
    expect(cold.status).toBe(503)
    expectNoSecret(cold.text)

    const draft = 'INSERT INTO drafts VALUES (randomblob(50000))'
    let accepted = 0
    while (accepted < 100 && (await postJson(served.base, '/db/lagos/execute', { sql: draft })).status === 200)
      accepted++
    expect(accepted).toBeGreaterThan(5)
    expect(accepted).toBeLessThan(40)
    expect(await failuresOf(served, 'lagos', 'execute', draft)).toEqual({
      status: 503,
      http: 'STORAGE_PENDING_LIMIT',
      socket: 'STORAGE_PENDING_LIMIT',
    })

    store.outage = false
    await expect
      .poll(async () => (await postJson(served.base, '/db/lagos/execute', { sql: draft })).status, { timeout: 20_000 })
      .toBe(200)
    const drafts = await postJson(served.base, '/db/lagos/query', { sql: 'SELECT count(*) AS drafts FROM drafts' })
    expect(drafts.text).toContain(`"drafts":${accepted + 1}`)
    await registry.shutdown()
    const kept = 'SELECT (SELECT count(note) FROM orders) AS orders, (SELECT count(*) FROM drafts) AS drafts'
    expect(readFromPieces(store.piecesOf('shops/lagos'), KEY, kept)).toEqual([{ orders: ORDERS, drafts: accepted + 1 }])
  }, 60_000)

  it('answers with an error for damaged pieces and for a key that is wrong, and serves the other customers', async () => {
    await seedShops(['lagos', 'accra'])
    for (const bytes of store.piecesOf('shops/lagos').values()) {
      for (let at = 0; at < bytes.length - 2000; at += 1024) bytes[at] ^= 1
    }
    const served = await serveRegistry(registryOn('second'), { acceptSql: true })
    const damaged = await postJson(served.base, '/db/lagos/query', { sql: COUNT_NOTES })
    expect({ status: damaged.status, code: errorCodeOf(damaged.body) }).toEqual({
      status: 500,
      code: 'STORAGE_CORRUPT',
    })
    expectNoSecret(damaged.text)
    const socket = await RawSocket.open(`${served.wsBase}/db/lagos`)
    expectNoSecret((await socket.closed).reason)
    const healthy = await postJson(served.base, '/db/accra/query', { sql: COUNT_NOTES })
    expect(healthy.text).toContain(`"orders":${ORDERS}`)

    const stranger = trackedRegistry({
      driver: betterSqlite3({ objectStorage: true, encryption: true, sqliteBindingPath: binding ?? undefined }),
      lifecycle: {
        autoOpen: {
          resolver: id => ({
            path: join(directory, `stranger-${id}.db`),
            options: { encryption: { key: () => randomBytes(32) }, storage: { store, name: `shops/${id}` } },
          }),
        },
      },
    })
    const unkeyed = await serveRegistry(stranger, { acceptSql: true })
    const refused = await postJson(unkeyed.base, '/db/accra/query', { sql: COUNT_NOTES })
    expect(refused.status).toBeGreaterThanOrEqual(400)
    expectNoSecret(refused.text)
    expect(refused.text).not.toContain(`${ORDERS}`)
    expect(existsSync(join(directory, 'stranger-accra.db'))).toBe(false)
  }, 60_000)
})
