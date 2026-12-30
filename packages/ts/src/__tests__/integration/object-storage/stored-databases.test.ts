import { randomBytes } from 'node:crypto'
import { setTimeout as delay } from 'node:timers/promises'
import { describe, expect, it, vi } from 'vitest'
import { rebuildFromPieces } from '../../helpers/independent-piece-reader.js'
import { readWithStockSqlite } from '../../helpers/independent-sqlcipher.js'
import { STORE_FAILURE } from '../../helpers/page-stores.js'
import {
  binding,
  codeOf,
  diskBytes,
  EVERY_ORDER,
  ExpectedOrders,
  filesHoldingBytes,
  MIB,
  type OrderRow,
  storedScene,
} from './harness.js'

const KEY = randomBytes(32)
const ONE_ORDER = 'SELECT note FROM orders WHERE id = ?'

describe.skipIf(binding === null).each([
  { label: 'a plaintext database', key: null },
  { label: 'an encrypted database', key: KEY },
])('$label in object storage', ({ key }) => {
  const scene = storedScene()

  it('answers on an empty disk and fetches only the pages that a query needs', async () => {
    const orders = new ExpectedOrders()
    const first = scene.registry()
    const firstDisk = scene.emptyDisk()
    const db = await first.open('shop', firstDisk, scene.options(key))
    await orders.create(db)
    for (let batch = 0; batch < 10; batch++) await orders.add(db, 500)
    await first.shutdown()
    orders.expectInStore(scene.store.piecesOf('shop'), key)
    const { file } = rebuildFromPieces(scene.store.piecesOf('shop'), key)

    const disk = scene.emptyDisk()
    const opened = await scene.registry().open('shop', disk, scene.options(key))
    scene.store.traffic.bytesRead = 0
    expect(await opened.query(ONE_ORDER, [2718])).toEqual([{ note: orders.notes.get(2718) }])
    expect(scene.store.traffic.bytesRead).toBeLessThan(file.length / 10)

    await orders.expectIn(opened)
    await orders.add(opened, 50)
    await opened.uploadToStorage()
    orders.expectInStore(scene.store.piecesOf('shop'), key)

    expect(() => readWithStockSqlite(disk, EVERY_ORDER)).toThrow()
    const plaintext = [...scene.store.piecesOf('shop').values()].filter(piece =>
      Buffer.from(piece).includes('confidential-'),
    )
    if (key === null) {
      expect(plaintext.length).toBeGreaterThan(0)
    } else {
      expect(plaintext).toEqual([])
      expect(filesHoldingBytes(scene.directory, 'confidential-')).toEqual([])
    }
  }, 120_000)

  it('keeps the pages on disk under the cache limit while scans pass over the whole database', async () => {
    const orders = new ExpectedOrders()
    const disk = scene.emptyDisk()
    const db = await scene.registry().open('shop', disk, scene.options(key, { cacheBytes: MIB }))
    await orders.create(db)
    for (let batch = 0; batch < 12; batch++) await orders.add(db, 500)
    await db.uploadToStorage()
    const { file } = rebuildFromPieces(scene.store.piecesOf('shop'), key)
    expect(file.length).toBeGreaterThan(4 * MIB)

    for (let scan = 0; scan < 3; scan++) {
      const [rows] = await Promise.all([db.query<OrderRow>(EVERY_ORDER), db.query('SELECT count(note) FROM orders')])
      orders.expectSameAs(rows)
      await expect.poll(() => db.storageStatus()?.cachedBytes, { timeout: 15_000 }).toBeLessThanOrEqual(MIB)
    }
    await expect.poll(() => diskBytes(disk), { timeout: 15_000 }).toBeLessThan(2 * MIB)

    const freed = await db.clearStorageCache()
    expect(freed).toBeGreaterThan(0)
    const before = scene.store.traffic.requests
    expect(await codeOf(db.query('SELECT count(note) FROM orders', [], { localPagesOnly: true }))).toBe(
      'STORAGE_PAGE_ABSENT',
    )
    expect(scene.store.traffic.requests).toBe(before)
    await orders.expectIn(db)
  }, 180_000)

  it('takes writes through an outage up to the limit, and refuses the next write without changing a row', async () => {
    const orders = new ExpectedOrders()
    const db = await scene.registry().open('shop', scene.emptyDisk(), scene.options(key, { maxPendingBytes: 2 * MIB }))
    await orders.create(db)
    await orders.add(db, 3000)
    await db.uploadToStorage()
    await db.clearStorageCache()

    scene.store.outage = true
    const absent = await db.query(ONE_ORDER, [1500]).catch(err => err)
    expect(absent).toMatchObject({ code: 'STORAGE_UNAVAILABLE' })
    expect(String(absent.cause?.message)).toBe(STORE_FAILURE)
    let refusal = 'RESOLVED'
    let accepted = 0
    await db.execute('CREATE TABLE drafts (id INTEGER PRIMARY KEY, note TEXT)')
    while (refusal === 'RESOLVED' && accepted < 1000) {
      refusal = await codeOf(
        db.transaction(async tx => {
          for (let row = 0; row < 5; row++) {
            await tx.execute('INSERT INTO drafts (note) VALUES (?)', [randomBytes(2000).toString('hex')])
          }
        }),
      )
      if (refusal === 'RESOLVED') accepted++
    }
    expect(refusal).toBe('STORAGE_PENDING_LIMIT')
    expect(accepted).toBeGreaterThan(10)
    expect(db.storageStatus()?.lastError?.code).toBe('STORAGE_UNAVAILABLE')
    expect(await db.query('SELECT count(*) AS drafts FROM drafts')).toEqual([{ drafts: accepted * 5 }])

    scene.store.outage = false
    await db.uploadToStorage()
    expect(db.storageStatus()).toMatchObject({ state: 'active', pendingBytes: 0 })
    expect(db.storageStatus()?.lastError).toBeUndefined()
    await orders.add(db, 100)
    await orders.expectIn(db)
    await db.uploadToStorage()
    orders.expectInStore(scene.store.piecesOf('shop'), key)
  }, 60_000)

  it('returns from a write only once the store holds it when the store confirms writes', async () => {
    const orders = new ExpectedOrders()
    const db = await scene
      .registry()
      .open('shop', scene.emptyDisk(), scene.options(key, { confirmWrites: 'store', uploadIntervalMs: 60_000 }))
    await orders.create(db)
    for (let write = 0; write < 5; write++) {
      await orders.add(db, 4)
      orders.expectInStore(scene.store.piecesOf('shop'), key)
    }
    await Promise.all(Array.from({ length: 20 }, () => orders.add(db, 1)))
    orders.expectInStore(scene.store.piecesOf('shop'), key)

    scene.store.outage = true
    expect(await codeOf(db.execute("INSERT INTO orders VALUES (900001, 'during the outage')"))).toBe(
      'STORAGE_UNAVAILABLE',
    )
    scene.store.outage = false
    await orders.add(db, 1)
    orders.notes.set(900001, 'during the outage')
    await orders.expectIn(db)
    orders.expectInStore(scene.store.piecesOf('shop'), key)
  }, 60_000)

  it('uploads what a closed database leaves on disk without another open, and frees the pages of a closed database', async () => {
    const orders = new ExpectedOrders()
    const registry = scene.registry()
    const disk = scene.emptyDisk()
    const options = scene.options(key, { uploadOnClose: false, uploadIntervalMs: 400 })
    const db = await registry.open('shop', disk, options)
    await orders.create(db)
    await orders.add(db, 1000)
    await db.uploadToStorage()
    await orders.add(db, 1000)
    scene.store.outage = true
    await registry.close('shop')
    await delay(600)
    expect(() => orders.expectInStore(scene.store.piecesOf('shop'), key)).toThrow()
    scene.store.outage = false
    await vi.waitFor(() => orders.expectInStore(scene.store.piecesOf('shop'), key), { timeout: 20_000, interval: 200 })
    await expect.poll(() => registry.clearStorageCache(disk), { timeout: 5000 }).toBeGreaterThan(0)

    const reopened = await registry.open('shop', disk, options)
    await orders.expectIn(reopened)
  }, 60_000)
})
