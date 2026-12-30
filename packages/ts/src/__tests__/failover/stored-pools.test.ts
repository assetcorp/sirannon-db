import { randomBytes, randomUUID } from 'node:crypto'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { describe, expect, it } from 'vitest'
import { Sirannon } from '../../core/sirannon.js'
import { createEtcdCoordinator } from '../../replication/coordinator/etcd.js'
import { ReplicationNode } from '../../replication/node.js'
import { ReplicationPool } from '../../replication/replication-pool.js'
import { type MemoryPageStore, memoryPageStore } from '../helpers/page-stores.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { clusterId, ids, onEtcd } from './page-cluster.js'
import { EVERY_NOTE, ExpectedNotes, eventually, type NoteRow, storedGroupDriver } from './stored-group.js'

const binding = builtSirannonSqliteBindingPath()
const SHOPS = ['lagos', 'accra', 'nairobi', 'cairo', 'tunis', 'dakar', 'lome', 'kigali']
const OPEN_GROUPS = 6

interface PooledNode {
  i: number
  nodeId: string
  pool: ReplicationPool
  node: ReplicationNode
  stop(): Promise<void>
}

function pooledShops(hosts: string[], directory: string, store: MemoryPageStore, confirmWrites: 'disk' | 'store') {
  const key = randomBytes(32)
  const keyPrefix = randomUUID()
  const driver = storedGroupDriver()
  const nodes = new Map<number, PooledNode>()
  const expected = new Map(SHOPS.map(shop => [shop, new ExpectedNotes()]))

  async function open(i: number): Promise<void> {
    const nodeId = ids[i]
    const coordinator = createEtcdCoordinator({ hosts, keyPrefix, allowInsecure: true })
    const registry = new Sirannon({ driver, writerPoolSize: 1 })
    const node = new ReplicationNode({
      nodeId,
      clusterId,
      coordinator,
      driver,
      transport: { host: '127.0.0.1', insecure: true },
      controller: { tickIntervalMs: 100 },
      sessionTtlMs: 3500,
    })
    const pool = new ReplicationPool({
      node,
      registry,
      maxOpen: OPEN_GROUPS,
      idleTimeoutMs: 400,
      maxRecovering: 1,
      resolve: shop => ({
        path: join(directory, `${nodeId}-${shop}.db`),
        options: {
          encryption: { key: () => Uint8Array.from(key) },
          storage: { store, name: shop, cacheBytes: 1024 * 1024, uploadIntervalMs: 1000, confirmWrites },
        },
        replication: { role: i ? 'replica' : 'primary', votingDataBearingNodeIds: ids, maxReplicaLagMs: 3000 },
      }),
    })
    await pool.start()
    nodes.set(i, {
      i,
      nodeId,
      pool,
      node,
      async stop() {
        nodes.delete(i)
        await pool.stop()
        await node.stop()
        await registry.shutdown()
        await coordinator.close()
      },
    })
  }

  const primaryOf = (shop: string) =>
    [...nodes.values()].find(({ nodeId, pool }) => pool.groupState(shop)?.currentPrimary?.nodeId === nodeId)

  async function onPrimary<T>(shop: string, work: (node: PooledNode) => Promise<T>): Promise<void> {
    await eventually(`${shop} answers on its primary`, async () => {
      await work(primaryOf(shop) ?? nodes.get(0) ?? [...nodes.values()][0])
      return true
    })
  }

  async function add(shop: string, count: number): Promise<void> {
    const notes = expected.get(shop)
    if (!notes) throw new Error(`Unknown shop ${shop}`)
    const rows = notes.next(count)
    await onPrimary(shop, ({ pool }) =>
      pool.withDatabase(shop, engine =>
        engine.transaction(async tx => {
          await tx.execute('CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY, note TEXT NOT NULL)')
          for (const { id, note } of rows) await tx.execute('INSERT OR REPLACE INTO notes VALUES (?, ?)', [id, note])
        }),
      ),
    )
    notes.keep(rows)
  }

  async function closeOnPrimary(shop: string): Promise<boolean> {
    const engine = primaryOf(shop)?.node.database(shop)
    if (!engine) return false
    await engine.database.close()
    return true
  }

  async function expectInStore(what: string): Promise<void> {
    for (const [shop, notes] of expected) {
      await eventually(`the store has the rows of ${shop} ${what}`, () => notes.checkStore(store, shop, key))
    }
  }

  async function expectOnPrimaries(): Promise<void> {
    for (const [shop, notes] of expected) {
      await onPrimary(shop, ({ pool }) =>
        pool.withDatabase(shop, async (_, database) => notes.check(await database.query<NoteRow>(EVERY_NOTE))),
      )
      await closeOnPrimary(shop)
    }
  }

  const everyPoolEmpty = () => [...nodes.values()].every(({ pool }) => pool.size === 0)

  async function expectOnDisks(): Promise<void> {
    for (const nodeId of ids) {
      for (const [shop, notes] of expected) {
        const registry = new Sirannon({ driver })
        try {
          const db = await registry.open(shop, join(directory, `${nodeId}-${shop}.db`), {
            encryption: { key: () => Uint8Array.from(key) },
            storage: { store, name: shop },
            readOnly: true,
          })
          notes.check(await db.query<NoteRow>(EVERY_NOTE))
        } finally {
          await registry.shutdown()
        }
      }
    }
  }

  return {
    nodes,
    open,
    primaryOf,
    add,
    closeOnPrimary,
    expectInStore,
    expectOnPrimaries,
    expectOnDisks,
    everyPoolEmpty,
  }
}

describe.skipIf(binding === null)('replication pools of stored databases', () => {
  it.each([
    'disk',
    'store',
  ] as const)('uploads the writes of every group that the host closes while a voter is away, confirmed on %s', async confirmWrites => {
    await onEtcd(async (directory, hosts) => {
      const store = memoryPageStore()
      const shops = pooledShops(hosts, directory, store, confirmWrites)
      try {
        await Promise.all(ids.map((_, i) => shops.open(i)))
        for (const shop of SHOPS) await shops.add(shop, 40)
        await eventually('every group closes', shops.everyPoolEmpty)

        const away = shops.primaryOf(SHOPS[0])
        if (!away) throw new Error('The first group has no primary')
        await away.stop()
        await eventually('every group has another primary', () => SHOPS.every(shop => shops.primaryOf(shop)))

        let closes = 0
        for (let round = 0; round < 3; round++) {
          for (const shop of SHOPS) {
            await shops.add(shop, 5)
            if (await shops.closeOnPrimary(shop)) closes++
          }
        }
        expect(closes).toBeGreaterThan(SHOPS.length)
        await shops.expectInStore('while the voter is away')

        if (confirmWrites === 'disk') {
          store.outage = true
          for (const shop of SHOPS) {
            await shops.add(shop, 5)
            await shops.closeOnPrimary(shop)
          }
          await delay(2000)
          store.outage = false
        }
        await shops.expectInStore('after the outage')
        await shops.expectOnPrimaries()

        await shops.open(away.i)
        await eventually(
          'the voter is in sync in every group',
          () => SHOPS.every(shop => shops.primaryOf(shop)?.pool.groupState(shop)?.inSyncNodeIds.length === 3),
          90_000,
        )
        for (const shop of SHOPS) await shops.add(shop, 5)
        await shops.expectInStore('after the return')
        await eventually('every group closes after the return', shops.everyPoolEmpty)
        for (const node of [...shops.nodes.values()]) await node.stop()
        await shops.expectOnDisks()
      } finally {
        store.outage = false
        for (const node of [...shops.nodes.values()]) await node.stop()
      }
    })
  }, 240_000)
})
