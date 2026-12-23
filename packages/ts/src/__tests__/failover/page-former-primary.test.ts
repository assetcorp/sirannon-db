import { randomUUID } from 'node:crypto'
import { mkdtemp, readdir, rm, stat } from 'node:fs/promises'
import net from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { expect, it } from 'vitest'
import { rolledBackChanges } from '../../replication/rolled-back-changes.js'
import { DATABASE_ID } from '../e2e/device-sync-server/harness.js'
import { startFaultProxy } from '../e2e/lib/fault-proxy.js'
import { loopbackEndpoint } from '../e2e/lib/loopback.js'
import { closeListener, listenOnLoopback } from '../e2e/lib/tcp-relay.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { cleanupRunResources, failoverRunPrefix, startEtcdCluster } from './docker.js'
import { clusterId, ids, onEtcd, pageCluster } from './page-cluster.js'

const binding = builtSirannonSqliteBindingPath()
const groupId = DATABASE_ID
const all = { writeConcern: { level: 'all', timeoutMs: 8000 } } as const
const majority = { writeConcern: { level: 'majority', timeoutMs: 8000 } } as const
const local = { writeConcern: { level: 'local' } } as const
const SHARED_ROWS = [
  { id: 1, label: 'shared-1' },
  { id: 2, label: 'shared-2' },
]
const LOCAL_ROWS = [
  { id: 50, label: 'only-on-the-old-primary' },
  { id: 51, label: 'only-on-the-old-primary' },
  { id: 52, label: 'only-on-the-old-primary' },
]
const AFTER_PROMOTION = { id: 3, label: 'after-the-promotion' }

async function freePort() {
  const server = net.createServer()
  const port = await listenOnLoopback(server)
  await closeListener(server)
  return port
}

function readItems(path: string) {
  const connection = new DatabaseSync(path, { readOnly: true })
  try {
    return connection.prepare('SELECT id, label FROM items ORDER BY id').all()
  } finally {
    connection.close()
  }
}

it.skipIf(!binding)('rejoins after pages from the previous primary arrive during a planned transfer', () =>
  onEtcd(async (directory, hosts) => {
    const { openNode, stop, nodes, engines, coordinators, until, route } = pageCluster(
      hosts,
      randomUUID(),
      groupId,
      directory,
    )
    const port = await freePort()
    const link = await startFaultProxy(port)
    route(0, port, loopbackEndpoint(link.port))
    const settled = (term: bigint) =>
      engines.every(engine => {
        const { coordinator, health } = engine.status()
        return (
          health.reason === 'in-sync' && coordinator?.primaryTerm === term && coordinator.inSyncNodeIds.length === 3
        )
      })
    try {
      await openNode(0, 6)
      await openNode(1)
      await openNode(2)
      await until(() => settled(1n))
      await engines[0].execute('CREATE TABLE items (id INTEGER, label TEXT)', [], all)
      await engines[0].execute('INSERT INTO items VALUES (1, ?)', [SHARED_ROWS[0].label], majority)
      link.stall()
      const inFlight = engines[0].execute('INSERT INTO items VALUES (50, ?)', [LOCAL_ROWS[0].label], majority).then(
        () => true,
        () => false,
      )
      await until(() => readItems(join(directory, `${ids[0]}.db`)).length === 2)
      await coordinators[0].promoteEligibleReplica({ clusterId, groupId, excludeNodeIds: [ids[0]] })
      await until(() => engines.every(engine => engine.status().coordinator?.primaryTerm === 2n))
      link.resume()
      await expect.poll(() => settled(3n), { timeout: 8000 }).toBe(true)
      expect(await inFlight).toBe(false)
      await engines[0].execute('INSERT INTO items VALUES (3, ?)', [AFTER_PROMOTION.label], all)
      for (const id of ids) expect(readItems(join(directory, `${id}.db`))).toEqual([SHARED_ROWS[0], AFTER_PROMOTION])
    } finally {
      link.resume()
      await Promise.allSettled(nodes.map((_, i) => stop(i)))
      await link.close()
    }
  }),
)

it.skipIf(!binding)(
  'keeps the writes that only a level 6 former primary held when a full copy replaces its file, and leaves no database image behind',
  async () => {
    const directory = await mkdtemp(join(tmpdir(), 'page-former-primary-'))
    const prefix = failoverRunPrefix()
    const external = process.env.SIRANNON_ETCD_ENDPOINT
    try {
      const hosts = external ? [external] : (await startEtcdCluster(prefix)).endpoints
      const cluster = pageCluster(hosts, randomUUID(), groupId, directory)
      const { startNode, openNode, stop, nodes, engines, coordinators, until, route } = cluster
      const formerPrimary = ids[0]
      const formerPrimaryFile = join(directory, `${formerPrimary}.db`)
      const port = await freePort()
      const link = await startFaultProxy(port)
      route(0, port, loopbackEndpoint(link.port))
      try {
        const { registry } = await startNode(0)
        const source = await registry.open(groupId, formerPrimaryFile)
        await source.execute('CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)')
        await source.watch('items')
        await stop(0)
        await openNode(0, 6)
        await openNode(1)
        await openNode(2)
        await until(() =>
          engines.every(e => e.status().health.canRead && e.status().coordinator?.inSyncNodeIds.length === 3),
        )
        for (const row of SHARED_ROWS)
          await engines[0].execute('INSERT INTO items VALUES (?, ?)', [row.id, row.label], all)

        link.refuse(true)
        link.cut()
        for (const row of LOCAL_ROWS)
          await engines[0].execute('INSERT INTO items VALUES (?, ?)', [row.id, row.label], local)
        expect(readItems(formerPrimaryFile)).toEqual([...SHARED_ROWS, ...LOCAL_ROWS])
        await stop(0)
        const survivors = engines.slice(1)
        await until(() => survivors.some(engine => engine.status().health.canWrite))
        const promoted = survivors.find(engine => engine.status().health.canWrite)
        if (!promoted) throw new Error('No replica took primary duty')
        await promoted.execute('INSERT INTO items VALUES (?, ?)', [AFTER_PROMOTION.id, AFTER_PROMOTION.label], majority)
        const term = (await coordinators[1].getReplicationGroupState(clusterId, groupId))?.primaryTerm

        link.refuse(false)
        await openNode(0)
        await until(
          () =>
            engines[0].status().health.canRead &&
            !!engines[0].status().coordinator?.inSyncNodeIds.includes(formerPrimary),
        )

        expect(readItems(formerPrimaryFile)).toEqual([...SHARED_ROWS, AFTER_PROMOTION])
        const kept = await rolledBackChanges(engines[0])
        expect(
          kept.map(change => ({
            table: change.tableName,
            operation: change.operation,
            row: JSON.parse(change.newData ?? 'null'),
            nodeId: change.nodeId,
            term: change.rolledBackInTerm,
            compared: change.comparedWithPrimary,
          })),
        ).toEqual(
          LOCAL_ROWS.map(row => ({
            table: 'items',
            operation: 'INSERT',
            row,
            nodeId: formerPrimary,
            term,
            compared: true,
          })),
        )
        const leftovers = async () =>
          (await readdir(directory)).filter(
            name => name.startsWith(`${formerPrimary}.db.pages-`) && name !== `${formerPrimary}.db.pages-local`,
          )
        expect(await leftovers()).toEqual([])

        const copiedFile = (await stat(formerPrimaryFile)).ino
        await coordinators[1].updateNodeMaintenance({
          clusterId,
          groupId,
          nodeId: formerPrimary,
          draining: false,
          repairing: true,
          faulted: false,
        })
        await until(async () => {
          const state = await coordinators[1].getReplicationGroupState(clusterId, groupId)
          return (
            !!state &&
            !state.repairingNodeIds.includes(formerPrimary) &&
            state.inSyncNodeIds.includes(formerPrimary) &&
            engines[0].status().health.canRead
          )
        })
        expect((await stat(formerPrimaryFile)).ino).not.toBe(copiedFile)
        expect(readItems(formerPrimaryFile)).toEqual([...SHARED_ROWS, AFTER_PROMOTION])
        expect(await rolledBackChanges(engines[0])).toEqual(kept)
        expect(await leftovers()).toEqual([])
      } finally {
        await Promise.allSettled(nodes.map((_, i) => stop(i)))
        await link.close()
      }
    } finally {
      if (!external) await cleanupRunResources(prefix)
      await rm(directory, { force: true, recursive: true })
    }
  },
)
