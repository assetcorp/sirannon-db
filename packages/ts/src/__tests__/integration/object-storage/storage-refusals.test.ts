import { randomBytes } from 'node:crypto'
import { existsSync } from 'node:fs'
import { describe, expect, it, vi } from 'vitest'
import type { StorageOptions } from '../../../core/storage/types.js'
import { betterSqlite3 } from '../../../drivers/better-sqlite3/index.js'
import { memoryPageStore } from '../../helpers/page-stores.js'
import { binding, codeOf, ExpectedOrders, MIB, storedScene } from './harness.js'

const KEY = randomBytes(32)
const OTHER_KEY = randomBytes(32)
const TRAILER_BYTES = 40

const INVALID_OPTIONS: Record<string, unknown>[] = [
  { name: '' },
  { name: 42 },
  { cacheBytes: 0 },
  { cacheBytes: Number.NaN },
  { maxPendingBytes: -1 },
  { maxPendingBytes: 1.5 },
  { uploadIntervalMs: 0 },
  { uploadIntervalMs: 2 ** 31 },
  { requestTimeoutMs: Number.POSITIVE_INFINITY },
  { confirmWrites: 'sometimes' },
  { uploadOnClose: 'yes' },
  { maxPendingBytes: MIB, uploadPendingBytes: MIB + 1 },
  { store: null },
  { store: { writePiece: async () => {} } },
  { cacheByte: MIB },
]

describe.skipIf(binding === null)('refusals of object storage mode', () => {
  const scene = storedScene()

  it('refuses each invalid option before it creates a file or sends a request', async () => {
    const registry = scene.registry()
    for (const invalid of INVALID_OPTIONS) {
      const disk = scene.emptyDisk()
      const storage = { ...scene.options().storage, ...invalid } as StorageOptions
      const label = JSON.stringify(invalid)
      expect(await codeOf(registry.open('shop', disk, { storage })), label).toBe('INVALID_STORAGE')
      expect(existsSync(disk), label).toBe(false)
    }
    for (const storageLimits of [{ cacheBytes: 0 }, { readThreads: 1025 }, { parallelRequests: -1 }, { threads: 4 }]) {
      const disk = scene.emptyDisk()
      const label = JSON.stringify(storageLimits)
      expect(await codeOf(scene.registry({ storageLimits }).open('shop', disk, scene.options())), label).toBe(
        'INVALID_STORAGE',
      )
      expect(existsSync(disk), label).toBe(false)
    }
    expect(scene.store.traffic.requests).toBe(0)
  })

  it('refuses a database that cannot hold absent pages', async () => {
    const { storage } = scene.options()
    expect(await codeOf(scene.registry().open('shop', ':memory:', { storage }))).toBe('STORAGE_UNSUPPORTED')
    const ordinary = scene.registry({ driver: betterSqlite3({ sqliteBindingPath: binding ?? undefined }) })
    expect(await codeOf(ordinary.open('shop', scene.emptyDisk(), { storage }))).toBe('STORAGE_UNSUPPORTED')
    const db = await scene.registry().open('counter', scene.emptyDisk())
    expect(db.storageStatus()).toBeNull()
    expect(await codeOf(db.uploadToStorage())).toBe('STORAGE_UNSUPPORTED')
    expect(await codeOf(db.holdStorage({ expiresInMs: 1000 }))).toBe('STORAGE_UNSUPPORTED')
  })

  it('refuses a wrong key, a wrong name, and the name of another database, and keeps every row', async () => {
    const orders = new ExpectedOrders()
    const disk = scene.emptyDisk()
    const first = scene.registry()
    const db = await first.open('shop', disk, scene.options(KEY))
    await orders.create(db)
    await orders.add(db, 500)
    await first.shutdown()
    const pieces = new Map(scene.store.piecesOf('shop'))

    const registry = scene.registry()
    expect(await codeOf(registry.open('shop', disk, scene.options(OTHER_KEY)))).not.toBe('RESOLVED')
    expect(await codeOf(registry.open('shop', disk, scene.options()))).not.toBe('RESOLVED')
    expect(await codeOf(registry.open('shop', scene.emptyDisk(), scene.options(OTHER_KEY)))).not.toBe('RESOLVED')
    expect(await codeOf(registry.open('shop', scene.emptyDisk(), scene.options()))).not.toBe('RESOLVED')
    expect(await codeOf(registry.open('shop', disk, scene.options(KEY, { name: 'market' })))).toBe('STORAGE_CONFLICT')
    expect(await codeOf(registry.open('shop', disk, { encryption: { key: () => Uint8Array.from(KEY) } }))).toBe(
      'STORAGE_REQUIRED',
    )
    const plainDisk = scene.emptyDisk()
    const plain = await registry.open('market', plainDisk)
    await plain.execute('CREATE TABLE orders (id INTEGER PRIMARY KEY, note TEXT NOT NULL)')
    await registry.close('market')
    expect(await codeOf(registry.open('market', plainDisk, scene.options()))).toBe('STORAGE_CONFLICT')
    expect(new Map(scene.store.piecesOf('shop'))).toEqual(pieces)

    const reopened = await registry.open('shop', disk, scene.options(KEY))
    await orders.expectIn(reopened)
  }, 60_000)

  it('returns an error and no false row when the store returns damaged, short, or missing pieces', async () => {
    const orders = new ExpectedOrders()
    const first = scene.registry()
    const db = await first.open('shop', scene.emptyDisk(), scene.options())
    await orders.create(db)
    await orders.add(db, 2500)
    await db.uploadToStorage()
    await orders.add(db, 1)
    await first.shutdown()
    const intact = new Map(scene.store.piecesOf('shop'))
    const pieces = scene.store.piecesOf('shop')
    const attempt = async () => {
      const registry = scene.registry()
      try {
        const opened = await registry.open('shop', scene.emptyDisk(), scene.options(null, { requestTimeoutMs: 2000 }))
        orders.expectSameAs(await opened.query('SELECT id, note FROM orders'))
        return 'RESOLVED'
      } catch (err) {
        return String((err as { code?: unknown }).code)
      } finally {
        await registry.shutdown()
      }
    }
    const restore = () => {
      pieces.clear()
      for (const [index, bytes] of intact) pieces.set(index, bytes)
    }

    for (const [index, bytes] of intact) {
      const damaged = bytes.slice()
      for (let at = 0; at < damaged.length - TRAILER_BYTES; at += 1024) damaged[at] ^= 1
      pieces.set(index, damaged)
    }
    expect(await attempt()).toBe('STORAGE_CORRUPT')
    restore()

    const readPieceRange = scene.store.readPieceRange
    scene.store.readPieceRange = async (name, index, offset, length) =>
      (await readPieceRange(name, index, offset, length)).subarray(0, length - 1)
    expect(await attempt()).toBe('STORAGE_UNAVAILABLE')
    scene.store.readPieceRange = readPieceRange

    pieces.clear()
    pieces.set(3, randomBytes(5000))
    expect(await attempt()).toBe('STORAGE_CORRUPT')
    restore()

    const largest = [...intact].sort(([, a], [, b]) => b.byteLength - a.byteLength)[0][0]
    expect(largest).toBeLessThan(Math.max(...intact.keys()))
    pieces.delete(largest)
    expect(['STORAGE_CORRUPT', 'STORAGE_UNAVAILABLE']).toContain(await attempt())
    restore()
    expect(await attempt()).toBe('RESOLVED')
  }, 60_000)

  it('stops the first of two servers that write to one database, and keeps every write of the second', async () => {
    const orders = new ExpectedOrders()
    const first = await scene.registry().open('shop', scene.emptyDisk(), scene.options())
    await orders.create(first)
    await orders.add(first, 200)
    await first.uploadToStorage()

    const second = await scene.registry().open('shop', scene.emptyDisk(), scene.options())
    await orders.add(second, 200)
    await second.uploadToStorage()
    await codeOf(first.execute("INSERT INTO orders VALUES (900001, 'from the first server')"))
    expect(await codeOf(first.uploadToStorage())).toBe('STORAGE_CONFLICT')
    await expect
      .poll(() => codeOf(first.execute("INSERT INTO orders (note) VALUES ('later')")), { timeout: 5000 })
      .toBe('STORAGE_CONFLICT')
    for (let batch = 0; batch < 5; batch++) {
      await orders.add(second, 50)
      await second.uploadToStorage()
    }
    await orders.expectIn(second)
    orders.expectInStore(scene.store.piecesOf('shop'), null)
  }, 60_000)

  it('confirms no write of a server that sleeps while another one takes over and deletes older pieces', async () => {
    const orders = new ExpectedOrders()
    const stored = scene.options(null, { confirmWrites: 'store' })
    const first = await scene.registry().open('shop', scene.emptyDisk(), stored)
    await orders.create(first)
    await orders.add(first, 200)
    const nextPieceOfFirst = Math.max(...scene.store.piecesOf('shop').keys()) + 1

    const second = await scene.registry().open('shop', scene.emptyDisk(), stored)
    await orders.add(second, 50)
    expect(scene.store.piecesOf('shop').has(nextPieceOfFirst)).toBe(true)
    vi.useFakeTimers({ toFake: ['Date'], now: Date.now() + 11 * 60_000 })
    try {
      await orders.add(second, 50)
      await expect.poll(() => scene.store.piecesOf('shop').has(nextPieceOfFirst), { timeout: 5000 }).toBe(false)
      expect(await codeOf(first.execute("INSERT INTO orders VALUES (900001, 'from the first server')"))).toBe(
        'STORAGE_CONFLICT',
      )
      await orders.add(second, 50)
      await orders.expectIn(second)
      orders.expectInStore(scene.store.piecesOf('shop'), null)
    } finally {
      vi.useRealTimers()
    }
  }, 60_000)

  it('keeps every write when uploads of a stopped server reach the store after its restart', async () => {
    const orders = new ExpectedOrders()
    const disk = scene.emptyDisk()
    const { store } = scene
    const options = scene.options(KEY, { requestTimeoutMs: 300, uploadOnClose: false })
    const { writePieceIfAbsent } = store
    const late: (() => Promise<unknown>)[] = []
    for (let restart = 0; restart < 3; restart++) {
      const registry = scene.registry()
      const db = await registry.open('shop', disk, options)
      if (restart === 0) await orders.create(db)
      await orders.add(db, 300)
      await db.uploadToStorage()
      orders.expectInStore(store.piecesOf('shop'), KEY)

      store.writePieceIfAbsent = (name, index, bytes) => {
        const kept = new Uint8Array(bytes)
        late.push(() => writePieceIfAbsent(name, index, kept))
        return new Promise(() => {})
      }
      await orders.add(db, 40)
      await expect.poll(() => late.length, { timeout: 5000 }).toBeGreaterThan(0)
      expect(await codeOf(db.uploadToStorage())).toBe('STORAGE_UNAVAILABLE')
      store.outage = true
      await registry.shutdown()
      store.outage = false
      store.writePieceIfAbsent = writePieceIfAbsent

      const reopened = scene.registry()
      const next = await reopened.open('shop', disk, options)
      await orders.add(next, 40)
      for (const arrive of late.splice(0)) await arrive()
      await orders.add(next, 40)
      await next.uploadToStorage()
      await orders.expectIn(next)
      orders.expectInStore(store.piecesOf('shop'), KEY)
      await reopened.shutdown()
    }
  }, 60_000)

  it('fails a request that the store never answers once the time limit passes', async () => {
    const orders = new ExpectedOrders()
    const store = memoryPageStore()
    const db = await scene
      .registry()
      .open('shop', scene.emptyDisk(), scene.options(null, { store, requestTimeoutMs: 300 }))
    await orders.create(db)
    await orders.add(db, 1000)
    await db.uploadToStorage()
    await db.clearStorageCache()
    let answer = () => {}
    const silence = new Promise<void>(resolve => {
      answer = resolve
    })
    store.beforeCall = () => silence
    const startedAt = performance.now()
    expect(await codeOf(db.query('SELECT count(note) FROM orders'))).toBe('STORAGE_UNAVAILABLE')
    expect(performance.now() - startedAt).toBeLessThan(8000)
    const limited = db.query('SELECT count(note) FROM orders', [], { executionTimeoutMs: 100 })
    expect(await codeOf(limited)).toBe('EXECUTION_TIMEOUT')
    store.beforeCall = null
    answer()
    await orders.expectIn(db)
  }, 60_000)
})
