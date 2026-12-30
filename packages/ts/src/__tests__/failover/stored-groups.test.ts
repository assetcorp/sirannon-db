import { setTimeout as delay } from 'node:timers/promises'
import { describe, expect, it } from 'vitest'
import type { StorageOptions } from '../../core/storage/types.js'
import { type MemoryPageStore, memoryPageStore } from '../helpers/page-stores.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { ids, onEtcd } from './page-cluster.js'
import { eventually, GROUP, type StoredGroup, storedGroup } from './stored-group.js'

const binding = builtSirannonSqliteBindingPath()

async function onStoredGroup(
  test: (group: StoredGroup, store: MemoryPageStore) => Promise<void>,
  storageOf: (i: number) => Partial<StorageOptions> = () => ({}),
): Promise<void> {
  await onEtcd(async (directory, hosts) => {
    const store = memoryPageStore()
    const group = storedGroup(hosts, directory, i => ({ ...storageOf(i), store }))
    try {
      await test(group, store)
    } finally {
      store.outage = false
      await group.stopAll()
    }
  })
}

async function openEveryNode(group: StoredGroup, rows: number): Promise<void> {
  for (let i = 0; i < ids.length; i++) await group.open(i)
  await group.createNotes()
  await group.add(rows)
  await group.expectInSync()
}

function primaryOf(group: StoredGroup): number {
  const at = group.primary()
  if (at === undefined) throw new Error('The group has no primary')
  return at
}

const storedBytes = (store: MemoryPageStore) =>
  [...store.piecesOf(GROUP).values()].reduce((sum, piece) => sum + piece.byteLength, 0)

describe.skipIf(binding === null)('replication groups in object storage', () => {
  it.each([
    { layout: 'one stored database', nameOf: () => GROUP },
    { layout: 'a stored database for each node', nameOf: (i: number) => `${GROUP}-${ids[i]}` },
  ])('keeps every row in $layout through lost disks and lost primaries', async ({ nameOf }) => {
    await onStoredGroup(
      async group => {
        await openEveryNode(group, 8000)
        await group.expectInStore('the first rows')
        await group.readFromStore('the first rows')

        await group.stop(2)
        await group.loseDisk(2)
        await group.add(50)
        await group.open(2)
        await group.expectInSync()
        await group.expectOnEveryNode('the rows after a lost disk')

        for (let turn = 0; turn < 2; turn++) {
          const lost = primaryOf(group)
          await group.stop(lost)
          await group.loseDisk(lost)
          await group.add(200)
          await group.expectInStore('the rows of the next primary')
          await group.readFromStore('the rows of the next primary')
          await group.open(lost)
          await group.expectInSync()
          await group.add(20)
          await group.expectOnEveryNode('the rows after the return')
        }
        await group.expectInStore('every row')
        await group.expectSoundFiles()
      },
      i => ({ name: nameOf(i) }),
    )
  }, 180_000)

  it('fetches only the pages that its queries need for a replica with an empty disk', async () => {
    await onStoredGroup(async (group, store) => {
      await openEveryNode(group, 20_000)
      await group.expectInStore('the first rows')
      const stored = storedBytes(store)
      await group.stop(2)
      await group.loseDisk(2)
      await group.add(10)
      store.traffic.bytesRead = 0
      await group.open(2)
      await group.expectInSync()
      const point = 'SELECT note FROM notes WHERE id = 9000'
      expect(await group.databaseOf(2).query(point)).toEqual([{ note: group.expected.notes.get(9000) }])
      expect(store.traffic.bytesRead).toBeLessThan(stored / 4)
      expect(group.databaseOf(2).storageStatus()?.cachedBytes).toBeLessThan(stored / 4)
    })
  }, 120_000)

  it('keeps its primary and accepts writes during an outage, and gives the store every row afterwards', async () => {
    await onStoredGroup(
      async (group, store) => {
        await openEveryNode(group, 4000)
        await group.expectInStore('the first rows')
        await group.expectOnEveryNode('the first rows')
        const first = primaryOf(group)
        const replica = (first + 1) % ids.length

        store.outage = true
        await group.add(2000)
        expect(primaryOf(group)).toBe(first)
        await group.expectInSync()
        await group.stop(replica)
        await group.loseDisk(replica)
        await group.add(10)
        await group.open(replica)
        await group.expectInSync()
        await group.expectOnEveryNode('the rows of the outage')

        await group.stop(first)
        await group.add(500)
        await group.expectOnEveryNode('the rows of the next primary during the outage')
        store.outage = false
        await group.expectInStore('the rows of the outage')
        await group.open(first)
        await group.expectInSync()
        await group.readFromStore('the rows after the outage')
        await group.expectSoundFiles()
      },
      () => ({ cacheBytes: 64 * 1024 * 1024 }),
    )
  }, 180_000)

  it('promotes a replica with an almost empty cache during an outage', async () => {
    await onStoredGroup(async (group, store) => {
      await openEveryNode(group, 8000)
      await group.expectInStore('the first rows')
      const first = primaryOf(group)
      const replicas = ids.map((_, i) => i).filter(i => i !== first)
      const cachedBytes = (i: number) => group.databaseOf(i).storageStatus()?.cachedBytes ?? 0
      const cleared = new Map<number, number>()
      for (const i of replicas) {
        await group.databaseOf(i).clearStorageCache()
        cleared.set(i, cachedBytes(i))
      }
      for (const i of replicas) {
        let last = 0
        await eventually(`${ids[i]} fetches pages before the outage`, async () => {
          const before = last
          last = cachedBytes(i)
          await delay(1000)
          return last > (cleared.get(i) ?? 0) && last === before
        })
        expect(cachedBytes(i)).toBeLessThan(storedBytes(store) / 4)
      }

      store.outage = true
      await group.stop(first)
      await eventually('a replica takes over', () => group.primary() !== undefined)
      await group.onPrimary('a new table during the outage', i =>
        group.engines[i].execute('CREATE TABLE IF NOT EXISTS drafts (id INTEGER PRIMARY KEY, body TEXT)'),
      )
      store.outage = false
      await group.add(100)
      await group.open(first)
      await group.expectInSync()
      await group.expectOnEveryNode('the rows after the outage')
      for (const i of group.live) expect(await group.databaseOf(i).query('SELECT * FROM drafts')).toEqual([])
      await group.expectInStore('the rows after the outage')
      await group.expectSoundFiles()
    })
  }, 180_000)

  it('waits for the store with a new replica while no node has every page on disk', async () => {
    await onStoredGroup(async (group, store) => {
      await openEveryNode(group, 8000)
      await group.expectInStore('the first rows')
      for (const i of group.live) await group.databaseOf(i).clearStorageCache()
      await group.stop(2)
      await group.loseDisk(2)
      store.outage = true
      await group.open(2)
      await group.add(20)
      await expect(group.databaseOf(2).query('SELECT count(note) FROM notes')).rejects.toThrow()
      store.outage = false
      await group.expectInSync()
      await group.expectOnEveryNode('the rows after the outage')
      await group.expectInStore('the rows after the outage')
    })
  }, 180_000)

  it('brings a stale replica up to date when the store lacks the pieces of its state', async () => {
    await onStoredGroup(async (group, store) => {
      await openEveryNode(group, 4000)
      await group.expectInStore('the first rows')
      await group.databaseOf(2).clearStorageCache()
      await group.stop(2)
      const before = [...store.piecesOf(GROUP).keys()]
      for (let turn = 1; turn <= 12; turn++) {
        await group.removeThrough(300 * turn)
        await group.add(500)
        await group.expectInStore('the later rows')
      }
      await group.onPrimary('a compaction', i => group.databaseOf(i).compact())
      await group.expectInStore('the compacted rows')
      await eventually('the store lacks the pieces of the stale replica', () =>
        before.every(piece => !store.piecesOf(GROUP).has(piece)),
      )
      await group.open(2)
      await group.expectInSync()
      await group.expectOnEveryNode('the later rows')
      await group.readFromStore('the later rows')
      await group.expectSoundFiles()
    })
  }, 180_000)

  it('compacts under writes on every node and in the store', async () => {
    await onStoredGroup(async group => {
      await openEveryNode(group, 3000)
      const fillPages = `INSERT INTO drafts WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3000)
        SELECT i, hex(zeroblob(450)) FROM n`
      for (const sql of ['CREATE TABLE drafts (id INTEGER PRIMARY KEY, body TEXT)', fillPages, 'DROP TABLE drafts']) {
        await group.onPrimary('the pages of the drafts', i => group.engines[i].execute(sql))
      }
      await group.expectInSync()
      const freePages = async (i: number) => {
        const [row] = await group.databaseOf(i).query<{ freelist_count: number }>('PRAGMA freelist_count')
        return row.freelist_count
      }
      expect(await freePages(primaryOf(group))).toBeGreaterThan(500)
      const writes = await group.whileWriting(() => group.onPrimary('a compaction', i => group.databaseOf(i).compact()))
      expect(writes).toBeGreaterThan(0)
      await group.expectOnEveryNode('the rows after the compaction')
      for (const i of group.live) expect(await freePages(i)).toBeLessThan(100)
      await group.expectInStore('the rows after the compaction')
      await group.readFromStore('the rows after the compaction')

      await group.stop(primaryOf(group))
      await group.add(100)
      await group.expectInStore('the rows after the loss of the primary')
      await group.readFromStore('the rows after the loss of the primary')
      await group.expectSoundFiles()
    })
  }, 180_000)

  it('moves every node into the store and out of it while clients write', async () => {
    await onStoredGroup(async (group, store) => {
      for (let i = 0; i < ids.length; i++) await group.open(i, {})
      await group.createNotes()
      await group.add(5000)
      await group.expectInSync()
      const first = primaryOf(group)
      const inOrder = [first, (first + 1) % ids.length, (first + 2) % ids.length]

      await group.whileWriting(async () => {
        for (const i of inOrder) await group.databaseOf(i).changeStorage(group.storage(i))
        await eventually('every node is in the mode', () =>
          inOrder.every(i => group.databaseOf(i).storageStatus()?.state === 'active'),
        )
      })
      await group.expectInStore('the rows after the move in')
      await group.readFromStore('the rows after the move in')

      await group.whileWriting(async () => {
        for (const i of inOrder) await group.databaseOf(i).changeStorage(null)
      })
      expect(inOrder.map(i => group.databaseOf(i).storageStatus())).toEqual([null, null, null])
      await group.expectOnEveryNode('the rows after the move out')
      store.outage = true
      await group.stop(first)
      await group.add(100)
      await group.expectOnEveryNode('the rows without the store')
      await group.expectSoundFiles()
    })
  }, 180_000)

  it('replaces the stored copy of a replica that loses its disk in a group that replicates rows', async () => {
    await onStoredGroup(
      async group => {
        const open = (i: number) => group.open(i, { storage: group.storage(i) }, 5)
        for (let i = 0; i < ids.length; i++) await open(i)
        await group.createNotes()
        await group.add(1500)
        await group.expectInSync()
        await group.expectInStore('the first rows')
        const lost = (primaryOf(group) + 1) % ids.length
        await group.stop(lost)
        await group.loseDisk(lost)
        await group.add(500)
        await open(lost)
        await group.expectInSync()
        await group.expectInStore('the rows after a lost disk')
        await group.readFromStore('the rows after a lost disk')
        await group.expectSoundFiles()
      },
      i => ({ name: `${GROUP}-${ids[i]}` }),
    )
  }, 180_000)

  it('deletes unused pieces while one replica fails to enter the mode', async () => {
    await onStoredGroup(async (group, store) => {
      for (let i = 0; i < ids.length; i++) await group.open(i, {})
      await group.createNotes()
      await group.add(3000)
      await group.expectInSync()
      const first = primaryOf(group)
      const failing = (first + 1) % ids.length
      let isBroken = true
      const broken: MemoryPageStore = {
        ...store,
        readPieceRange: async (name, index, offset, length) => {
          if (isBroken) throw new Error('403 Forbidden')
          return store.readPieceRange(name, index, offset, length)
        },
      }
      for (const i of ids.keys()) {
        const options = i === failing ? { ...group.storage(i), store: broken } : group.storage(i)
        void group
          .databaseOf(i)
          .changeStorage(options)
          .catch(() => undefined)
      }
      const isPrimaryStored = () => group.databaseOf(first).storageStatus()?.state === 'active'
      await eventually('the primary is in the mode', isPrimaryStored)
      const before = [...store.piecesOf(GROUP).keys()]
      for (let turn = 1; turn <= 6; turn++) {
        await group.removeThrough(500 * turn)
        await group.add(500)
        await group.databaseOf(first).uploadToStorage()
      }
      await eventually('the primary deletes unused pieces', () =>
        before.some(piece => !store.piecesOf(GROUP).has(piece)),
      )
      expect(group.databaseOf(failing).storageStatus()?.state).not.toBe('active')
      isBroken = false
      await group.expectInStore('every row')
      await group.readFromStore('every row')
      await group.expectSoundFiles()
    })
  }, 180_000)

  it('confirms a write only once the store has it, also after the loss of a primary', async () => {
    await onStoredGroup(
      async (group, store) => {
        await openEveryNode(group, 100)
        const expectConfirmedInStore = () => group.expected.checkStore(store, GROUP, group.key)
        for (let write = 0; write < 10; write++) {
          await group.add(5)
          expectConfirmedInStore()
        }
        await group.add(5, { writeConcern: { level: 'local' } })
        expectConfirmedInStore()

        store.outage = true
        const text = 'a write during the outage'
        const refused = group.engines[primaryOf(group)].execute('INSERT INTO notes VALUES (1000000, ?)', [text])
        await expect(refused).rejects.toMatchObject({ code: 'STORAGE_UNAVAILABLE' })
        store.outage = false
        group.expected.notes.set(1_000_000, text)
        await group.add(5)
        expectConfirmedInStore()

        for (let turn = 0; turn < 2; turn++) {
          const lost = primaryOf(group)
          await group.whileWriting(() => group.stop(lost))
          await group.add(5)
          expectConfirmedInStore()
          await group.open(lost)
          await group.expectInSync()
        }
        await group.expectOnEveryNode('every confirmed row')
      },
      () => ({ confirmWrites: 'store' }),
    )
  }, 180_000)
})
