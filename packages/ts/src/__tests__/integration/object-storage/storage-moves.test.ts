import { randomBytes } from 'node:crypto'
import { readFileSync, writeFileSync } from 'node:fs'
import { describe, expect, it } from 'vitest'
import { readWithIndependentAegis } from '../../helpers/independent-aegis.js'
import {
  binding,
  codeOf,
  EVERY_ORDER,
  ExpectedOrders,
  filesHoldingBytes,
  type OrderRow,
  storedScene,
  whileWriting,
} from './harness.js'

const KEY = randomBytes(32)
const NEW_KEY = randomBytes(32)
const LONG_RANGE_BYTES = 256 * 1024
const keyOption = (key: Uint8Array | null) => (key === null ? null : () => Uint8Array.from(key))

describe.skipIf(binding === null)('moves of an open database', () => {
  const scene = storedScene()

  it.each([
    { label: 'a plaintext database', key: null },
    { label: 'an encrypted database', key: KEY },
  ])('moves $label into the store and out of it while it takes writes', async ({ key }) => {
    const orders = new ExpectedOrders()
    const registry = scene.registry()
    const disk = scene.emptyDisk()
    const { storage, ...ordinary } = scene.options(key)
    const db = await registry.open('shop', disk, ordinary)
    await orders.create(db)
    await orders.add(db, 3000)

    const moveIn = await whileWriting(db, orders, () => db.changeStorage(storage ?? null))
    expect(moveIn.result).toMatchObject({ state: 'active' })
    expect(moveIn.writes).toBeGreaterThan(0)
    await orders.expectIn(db)
    await db.uploadToStorage()
    orders.expectInStore(scene.store.piecesOf('shop'), key)
    await db.clearStorageCache()
    expect(await codeOf(db.changeStorage({ ...scene.options().storage, store: scene.store, name: 'market' }))).toBe(
      'STORAGE_CONFLICT',
    )

    await db.execute('CREATE TABLE visits (id INTEGER PRIMARY KEY)')

    let releaseLongRanges = () => {}
    const longRanges = new Promise<void>(resolve => {
      releaseLongRanges = resolve
    })
    const { readPieceRange } = scene.store
    scene.store.readPieceRange = async (name, index, offset, length) => {
      if (length > LONG_RANGE_BYTES) await longRanges
      return readPieceRange(name, index, offset, length)
    }
    const move = db.changeStorage(null)
    for (let id = 1; id <= 5; id++) await db.execute('INSERT INTO visits VALUES (?)', [id])
    await expect.poll(() => db.storageStatus()?.state, { timeout: 20_000 }).toBe('leaving')
    releaseLongRanges()
    expect((await whileWriting(db, orders, () => move)).result).toBeNull()
    expect(db.storageStatus()).toBeNull()
    expect(await db.query('SELECT count(*) AS visits FROM visits')).toEqual([{ visits: 5 }])
    await orders.expectIn(db)
    await registry.close('shop')
    orders.expectSameAs(readWithIndependentAegis<OrderRow>(disk, key, EVERY_ORDER))
    expect(readWithIndependentAegis(disk, key, 'PRAGMA integrity_check')).toEqual([{ integrity_check: 'ok' }])

    scene.store.outage = true
    const alone = await registry.open('shop', disk, ordinary)
    await orders.add(alone, 10)
    await orders.expectIn(alone)
  }, 90_000)

  it('keeps an ordinary database at work when the store fails during a move, and finishes a later move', async () => {
    const orders = new ExpectedOrders()
    const disk = scene.emptyDisk()
    const { storage, ...ordinary } = scene.options()
    const db = await scene.registry().open('shop', disk, ordinary)
    await orders.create(db)
    await orders.add(db, 2000)
    let writes = 0
    scene.store.beforeCall = call => {
      if (call === 'writePieceIfAbsent' && ++writes > 1) throw new Error('503 Slow Down')
    }
    expect(await codeOf(db.changeStorage(storage ?? null))).toBe('STORAGE_UNAVAILABLE')
    await orders.add(db, 100)
    await orders.expectIn(db)
    scene.store.beforeCall = null
    expect(await db.changeStorage(storage ?? null)).toMatchObject({ state: 'active' })
    await db.uploadToStorage()
    await orders.expectIn(db)
    orders.expectInStore(scene.store.piecesOf('shop'), null)

    await db.clearStorageCache()
    scene.store.outage = true
    expect(await codeOf(db.changeStorage(null))).toBe('STORAGE_UNAVAILABLE')
    scene.store.outage = false
    await orders.add(db, 10)
    await db.changeStorage(null)
    await orders.expectIn(db)
  }, 90_000)

  it('opens the ordinary file after a crash at the end of a move out, with every later write', async () => {
    const orders = new ExpectedOrders()
    const disk = scene.emptyDisk()
    const first = scene.registry()
    const db = await first.open('shop', disk, scene.options(KEY))
    await orders.create(db)
    await orders.add(db, 2000)
    await db.uploadToStorage()
    await db.clearStorageCache()

    let releaseReads = () => {}
    const reads = new Promise<void>(resolve => {
      releaseReads = resolve
    })
    scene.store.beforeCall = call => (call === 'readPieceRange' ? reads : undefined)
    const move = db.changeStorage(null)
    await expect.poll(() => db.storageStatus()?.state, { timeout: 20_000 }).toBe('leaving')
    const stateDuringMove = readFileSync(`${disk}-root`)
    releaseReads()
    expect(await move).toBeNull()
    await orders.add(db, 100)
    await first.shutdown()
    writeFileSync(`${disk}-root`, stateDuringMove)

    for (let turn = 0; turn < 2; turn++) {
      const registry = scene.registry()
      const reopened = await registry.open('shop', disk, scene.options(KEY))
      expect(reopened.storageStatus()).toBeNull()
      await orders.add(reopened, 10)
      await orders.expectIn(reopened)
      await registry.shutdown()
    }
    orders.expectSameAs(readWithIndependentAegis<OrderRow>(disk, KEY, EVERY_ORDER))
  }, 90_000)

  it('changes the key and compacts a stored database while it takes writes', async () => {
    const orders = new ExpectedOrders()
    const registry = scene.registry()
    const disk = scene.emptyDisk()
    const db = await registry.open('shop', disk, scene.options(KEY))
    await orders.create(db)
    await orders.add(db, 3000)
    for (let id = 1; id <= 1500; id += 2) await orders.remove(db, id)
    await db.uploadToStorage()

    const change = await whileWriting(db, orders, () => db.changeEncryption({ key: keyOption(NEW_KEY) }))
    expect(change.writes).toBeGreaterThan(0)
    await orders.expectIn(db)
    await db.uploadToStorage()
    orders.expectInStore(scene.store.piecesOf('shop'), NEW_KEY)
    expect(() => orders.expectInStore(scene.store.piecesOf('shop'), KEY)).toThrow()

    const compaction = await whileWriting(db, orders, () => db.compact())
    expect(compaction.writes).toBeGreaterThan(0)
    await orders.expectIn(db)
    await db.uploadToStorage()
    orders.expectInStore(scene.store.piecesOf('shop'), NEW_KEY)
    expect(filesHoldingBytes(scene.directory, 'confidential-')).toEqual([])

    await registry.shutdown()
    const later = scene.registry()
    expect(await codeOf(later.open('shop', disk, scene.options(KEY)))).not.toBe('RESOLVED')
    await orders.expectIn(await later.open('shop', disk, scene.options(NEW_KEY)))
    const elsewhere = await scene.registry().open('shop', scene.emptyDisk(), scene.options(NEW_KEY))
    await orders.expectIn(elsewhere)
  }, 90_000)
})
