import { randomBytes, randomInt } from 'node:crypto'
import { existsSync } from 'node:fs'
import { setTimeout as delay } from 'node:timers/promises'
import { describe, expect, it } from 'vitest'
import { restoreBackup } from '../../../backup/index.js'
import type { Database } from '../../../core/database.js'
import { readWithIndependentAegis } from '../../helpers/independent-aegis.js'
import { readFromPieces } from '../../helpers/independent-piece-reader.js'
import { memoryPageStore, type Pieces } from '../../helpers/page-stores.js'
import {
  binding,
  codeOf,
  diskBytes,
  EVERY_ORDER,
  ExpectedOrders,
  MIB,
  type OrderRow,
  storedDriver,
  storedScene,
} from './harness.js'

const KEY = randomBytes(32)
const OTHER_KEY = randomBytes(32)
const LONG_READ = `
  WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400000)
  SELECT (SELECT count(*) FROM stock) AS products, count(*) AS steps FROM n`

interface StockTotals {
  version: number
  products: number
  units: number
}

async function writeStock(db: Database, units: Map<number, number>, version: number): Promise<void> {
  await db.transaction(async tx => {
    if (version % 10 === 0) {
      for (const id of [...units.keys()].slice(0, Math.floor(units.size / 2))) {
        await tx.execute('DELETE FROM stock WHERE id = ?', [id])
        units.delete(id)
      }
    }
    for (let change = 0; change < 60; change++) {
      const id = randomInt(1, 4000)
      const amount = randomInt(1, 1000)
      await tx.execute('INSERT OR REPLACE INTO stock VALUES (?, ?, ?)', [id, amount, randomBytes(400)])
      units.set(id, amount)
    }
    const sum = [...units.values()].reduce((total, amount) => total + amount, 0)
    await tx.execute('UPDATE totals SET version = ?, products = ?, units = ?', [version, units.size, sum])
  })
}

describe.skipIf(binding === null)('copies of a stored database', () => {
  const scene = storedScene()

  it('uploads only whole commits while long reads, deletions, and vacuums overlap', async () => {
    const db = await scene.registry().open('shop', scene.emptyDisk(), {
      ...scene.options(KEY, { uploadIntervalMs: 20 }),
      readPoolSize: 3,
    })
    await db.execute('CREATE TABLE stock (id INTEGER PRIMARY KEY, units INTEGER NOT NULL, photo BLOB NOT NULL)')
    await db.execute(
      'CREATE TABLE totals (version INTEGER NOT NULL, products INTEGER NOT NULL, units INTEGER NOT NULL)',
    )
    await db.execute('INSERT INTO totals VALUES (0, 0, 0)')
    await db.uploadToStorage()
    const units = new Map<number, number>()
    let reading = true
    const readers = [0, 1].map(async () => {
      while (reading) await db.query(LONG_READ)
    })
    const versions = new Set<number>()
    try {
      for (let version = 1; version <= 60; version++) {
        await writeStock(db, units, version)
        if (version % 15 === 0) await db.execute('VACUUM')
        if (version % 7 === 0) await db.uploadToStorage()
        await delay(randomInt(12))
        const pieces = new Map(scene.store.piecesOf('shop'))
        const [totals] = readFromPieces<StockTotals>(pieces, KEY, 'SELECT * FROM totals')
        const [stock] = readFromPieces<StockTotals>(
          pieces,
          KEY,
          'SELECT count(*) AS products, coalesce(sum(units), 0) AS units FROM stock',
        )
        expect(stock).toEqual({ products: totals.products, units: totals.units })
        expect(readFromPieces(pieces, KEY, 'PRAGMA integrity_check')).toEqual([{ integrity_check: 'ok' }])
        if (version % 7 === 0) expect(totals.version).toBe(version)
        versions.add(totals.version)
      }
    } finally {
      reading = false
      await Promise.all(readers)
    }
    expect(versions.size).toBeGreaterThan(8)
  }, 90_000)

  it('keeps the pieces of a hold through later writes and a restart, and deletes them after the release', async () => {
    const orders = new ExpectedOrders()
    const disk = scene.emptyDisk()
    const first = scene.registry()
    const db = await first.open('shop', disk, scene.options(KEY))
    await orders.create(db)
    await orders.add(db, 1500)
    const hold = await db.holdStorage({ expiresInMs: 60 * 60_000 })
    const held = [...orders.rows]

    for (let id = 1; id <= 1200; id++) await orders.remove(db, id)
    await orders.add(db, 800)
    await db.uploadToStorage()
    await first.shutdown()
    const reopened = await scene.registry().open('shop', disk, scene.options(KEY))
    await orders.add(reopened, 800)
    await reopened.compact()
    await reopened.uploadToStorage()

    const pieces = scene.store.piecesOf('shop')
    const copy = memoryPageStore()
    for (const { index, byteLength } of hold.pieces) {
      expect(pieces.get(index)?.byteLength).toBe(byteLength)
      await copy.writePieceIfAbsent('branch', index, await scene.store.readPiece('shop', index))
    }
    const branchOptions = scene.options(KEY, { store: copy, name: 'branch' })
    const branch = await scene.registry().open('branch', scene.emptyDisk(), branchOptions)
    expect(await branch.query(EVERY_ORDER)).toEqual(held)
    await branch.execute('DELETE FROM orders')
    await branch.uploadToStorage()
    expect(readFromPieces(copy.piecesOf('branch'), KEY, EVERY_ORDER)).toEqual([])
    await orders.expectIn(reopened)

    await reopened.releaseStorageHold(hold.id)
    await expect.poll(() => hold.pieces.filter(({ index }) => pieces.has(index)).length, { timeout: 5000 }).toBe(0)
    orders.expectInStore(pieces, KEY)
    for (const expiresInMs of [0, -1, 1.5, Number.NaN]) {
      expect(await codeOf(reopened.holdStorage({ expiresInMs }))).toBe('INVALID_STORAGE')
    }
  }, 180_000)

  it('restores a backup into the store with little disk, and refuses a taken name and a wrong key', async () => {
    const orders = new ExpectedOrders()
    const destination = memoryPageStore()
    const source = await scene.registry().open('shop', scene.emptyDisk(), {
      ...scene.options(KEY),
      backups: { destination, intervalMs: 60_000 },
    })
    await orders.create(source)
    for (let batch = 0; batch < 8; batch++) await orders.add(source, 500)
    await source.clearStorageCache()
    await source.captureBackupChanges()
    for (let id = 1; id <= 300; id++) await orders.remove(source, id)
    await orders.add(source, 400)
    await source.captureBackupChanges()

    const restore = (destPath: string, name: string, key: Uint8Array, replaceExisting = false) =>
      restoreBackup({
        destination,
        driver: storedDriver(),
        destPath,
        encryption: { key: () => Uint8Array.from(key) },
        storage: { store: scene.store, name, cacheBytes: MIB, uploadIntervalMs: 50 },
        replaceExisting,
      })

    const disk = scene.emptyDisk()
    await restore(disk, 'restored', KEY)
    expect(diskBytes(disk)).toBeLessThan(3 * MIB)
    orders.expectInStore(scene.store.piecesOf('restored'), KEY)
    const ordinary = scene.emptyDisk()
    await restoreBackup({
      destination,
      driver: storedDriver(),
      destPath: ordinary,
      encryption: { key: () => Uint8Array.from(KEY) },
    })
    orders.expectSameAs(readWithIndependentAegis<OrderRow>(ordinary, KEY, EVERY_ORDER))

    const before = new Map(scene.store.piecesOf('restored'))
    expect(await codeOf(restore(scene.emptyDisk(), 'restored', KEY))).toBe('STORAGE_CONFLICT')
    expect(new Map(scene.store.piecesOf('restored'))).toEqual(before)
    const wrong = scene.emptyDisk()
    expect(await codeOf(restore(wrong, 'wrong', randomBytes(32)))).not.toBe('RESOLVED')
    expect(existsSync(wrong)).toBe(false)
    expect(scene.store.piecesOf('wrong').size).toBe(0)

    const restored = await scene.registry().open('restored', disk, scene.options(KEY, { name: 'restored' }))
    await orders.expectIn(restored)
    await orders.add(restored, 100)
    await restored.uploadToStorage()
    orders.expectInStore(scene.store.piecesOf('restored'), KEY)
  }, 180_000)

  it('keeps the earlier database until a restore over it ends, and then stops the server that uses it', async () => {
    const backedUp = new ExpectedOrders()
    const destination = memoryPageStore()
    const source = await scene
      .registry()
      .open('source', scene.emptyDisk(), { backups: { destination, intervalMs: 60_000 } })
    await backedUp.create(source)
    for (let batch = 0; batch < 6; batch++) await backedUp.add(source, 500)
    await source.captureBackupChanges()

    const earlier = new ExpectedOrders()
    const server = await scene.registry().open('shop', scene.emptyDisk(), scene.options())
    await earlier.create(server)
    await earlier.add(server, 300)
    await server.uploadToStorage()
    const disk = scene.emptyDisk()
    const restore = () =>
      restoreBackup({
        destination,
        driver: storedDriver(),
        destPath: disk,
        storage: { store: scene.store, name: 'shop', cacheBytes: MIB },
        replaceExisting: true,
      })

    let writes = 0
    scene.store.beforeCall = call => {
      if (call === 'writePieceIfAbsent' && ++writes > 1) throw new Error('503 Slow Down')
    }
    expect(await codeOf(restore())).toBe('STORAGE_UNAVAILABLE')
    scene.store.beforeCall = null
    earlier.expectInStore(scene.store.piecesOf('shop'), null)
    await earlier.add(server, 50)
    await server.uploadToStorage()
    earlier.expectInStore(scene.store.piecesOf('shop'), null)

    await restore()
    backedUp.expectInStore(scene.store.piecesOf('shop'), null)
    await codeOf(server.execute("INSERT INTO orders VALUES (900001, 'from the earlier server')"))
    expect(await codeOf(server.uploadToStorage())).toBe('STORAGE_CONFLICT')
    const restored = await scene.registry().open('shop', disk, scene.options())
    await backedUp.expectIn(restored)
    await backedUp.add(restored, 50)
    await restored.uploadToStorage()
    backedUp.expectInStore(scene.store.piecesOf('shop'), null)
  }, 90_000)

  it('keeps the pieces of a hold through a restore under another key', async () => {
    const orders = new ExpectedOrders()
    const destination = memoryPageStore()
    const plain = await scene.registry().open('source', scene.emptyDisk(), {
      encryption: { key: () => Uint8Array.from(OTHER_KEY) },
      backups: { destination, intervalMs: 60_000 },
    })
    await orders.create(plain)
    await orders.add(plain, 1000)
    await plain.captureBackupChanges()

    const earlier = new ExpectedOrders()
    const first = scene.registry()
    const db = await first.open('shop', scene.emptyDisk(), scene.options(KEY))
    await earlier.create(db)
    await earlier.add(db, 1000)
    const hold = await db.holdStorage({ expiresInMs: 60 * 60_000 })
    await first.shutdown()

    const disk = scene.emptyDisk()
    await restoreBackup({
      destination,
      driver: storedDriver(),
      destPath: disk,
      encryption: { key: () => Uint8Array.from(OTHER_KEY) },
      storage: { store: scene.store, name: 'shop', cacheBytes: MIB },
      replaceExisting: true,
    })
    const restored = await scene.registry().open('shop', disk, scene.options(OTHER_KEY))
    for (let batch = 0; batch < 4; batch++) {
      await orders.add(restored, 300)
      await restored.uploadToStorage()
    }
    await restored.compact()
    await restored.uploadToStorage()
    orders.expectInStore(scene.store.piecesOf('shop'), OTHER_KEY)
    const held = new Map(hold.pieces.map(({ index }) => [index, scene.store.piecesOf('shop').get(index)]))
    expect([...held.values()].every(piece => piece !== undefined)).toBe(true)
    earlier.expectInStore(held as Pieces, KEY)
  }, 90_000)

  it('finishes a restore whose last answer from the store is lost, by a second restore and by an open', async () => {
    const orders = new ExpectedOrders()
    const destination = memoryPageStore()
    const source = await scene
      .registry()
      .open('source', scene.emptyDisk(), { backups: { destination, intervalMs: 60_000 } })
    await orders.create(source)
    await orders.add(source, 1500)
    await source.captureBackupChanges()
    const restore = (destPath: string, name: string) =>
      restoreBackup({
        destination,
        driver: storedDriver(),
        destPath,
        replaceExisting: true,
        storage: { store: scene.store, name, cacheBytes: MIB },
      })
    const { writePieceIfAbsent } = scene.store
    let writes = 0
    scene.store.beforeCall = call => {
      if (call === 'writePieceIfAbsent') writes++
    }
    await restore(scene.emptyDisk(), 'counted')
    scene.store.beforeCall = null
    const lastWrite = writes

    for (const ending of ['restore', 'open']) {
      const disk = scene.emptyDisk()
      const ordinary = scene.registry()
      const earlier = await ordinary.open(ending, disk)
      await earlier.execute('CREATE TABLE earlier (id INTEGER PRIMARY KEY)')
      await ordinary.close(ending)
      writes = 0
      scene.store.writePieceIfAbsent = async (...piece) => {
        const answer = await writePieceIfAbsent(...piece)
        if (++writes >= lastWrite) {
          scene.store.outage = true
          throw new Error('socket hang up')
        }
        return answer
      }
      expect(await codeOf(restore(disk, ending))).toBe('STORAGE_UNAVAILABLE')
      scene.store.outage = false
      scene.store.writePieceIfAbsent = writePieceIfAbsent
      orders.expectInStore(scene.store.piecesOf(ending), null)
      expect(await codeOf(scene.registry().open(ending, disk))).toBe('STORAGE_REQUIRED')

      if (ending === 'restore') await restore(disk, ending)
      const db = await scene.registry().open(ending, disk, scene.options(null, { name: ending }))
      await orders.expectIn(db)
      await db.execute("INSERT INTO orders VALUES (900001, 'after the restore')")
      await db.uploadToStorage()
      expect(readFromPieces(scene.store.piecesOf(ending), null, 'SELECT note FROM orders WHERE id = 900001')).toEqual([
        { note: 'after the restore' },
      ])
    }
  }, 90_000)
})
