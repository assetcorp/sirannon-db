import { randomBytes, randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { expect, it } from 'vitest'
import { Sirannon } from '../../core/sirannon.js'
import { betterSqlite3 } from '../../drivers/better-sqlite3/index.js'
import { createEtcdCoordinator } from '../../replication/coordinator/etcd.js'
import type { ReplicationEngine } from '../../replication/engine.js'
import { ReplicationNode } from '../../replication/node.js'
import { authenticateSession, DATABASE_ID, deviceChange, push, wireBatch } from '../e2e/device-sync-server/harness.js'
import { listenOnLoopback } from '../e2e/lib/listening-server.js'
import { readWithIndependentAegis } from '../helpers/independent-aegis.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { cleanupRunResources, failoverRunPrefix, startEtcdCluster } from './docker.js'

const binding = builtSirannonSqliteBindingPath()
const ids = ['warehouse', 'store', 'depot']
const all = { writeConcern: { level: 'all', timeoutMs: 8000 } } as const
const clusterId = 'stock'
const groupId = DATABASE_ID

it.skipIf(!binding)('keeps an encrypted transaction and its trigger result when the primary fails', () =>
  exercise(false),
)

it.skipIf(!binding)('continues to replicate rows when a different key prevents the upgrade', () => exercise(true))

async function exercise(differentKey: boolean) {
  const directory = await mkdtemp(join(tmpdir(), 'page-replication-'))
  const prefix = failoverRunPrefix()
  const keyPrefix = randomUUID()
  const key = randomBytes(32)
  const otherKey = randomBytes(32)
  const registries: Sirannon[] = []
  const coordinators: ReturnType<typeof createEtcdCoordinator>[] = []
  const nodes: ReplicationNode[] = []
  const engines: ReplicationEngine[] = []
  const errors = new Set<string>()
  let operation = 'open the group'
  const external = process.env.SIRANNON_ETCD_ENDPOINT
  async function pushLabels(node: ReplicationEngine, batch: Record<string, unknown>, applied: number) {
    const registry = registries[engines.indexOf(node)]
    const server = await listenOnLoopback(registry, { acceptDeviceSync: true, authenticate: authenticateSession })
    try {
      const answer = await push('http://127.0.0.1:' + server.listeningPort, batch, 1)
      expect([answer.status, answer.body]).toEqual([200, { applied, skipped: 1 - applied, conflicts: 0 }])
    } finally {
      await server.close()
    }
  }
  async function stop(i: number) {
    await nodes[i]?.stop()
    await registries[i]?.shutdown()
    await coordinators[i]?.close()
  }
  async function until(check: () => boolean | Promise<boolean>) {
    const end = Date.now() + 15000
    while (Date.now() < end) {
      if (await check()) return
      await delay(50)
    }
    const group = await Promise.any(coordinators.map(c => c.getReplicationGroupState(clusterId, groupId)))
    throw new Error(
      JSON.stringify({ errors: [...errors], group, health: engines.map(e => e.status().health) }, (_, value) =>
        typeof value === 'bigint' ? String(value) : value,
      ),
    )
  }
  try {
    const hosts = external ? [external] : (await startEtcdCluster(prefix)).endpoints
    async function openNode(i: number) {
      const nodeId = ids[i]
      const coordinator = createEtcdCoordinator({ hosts, keyPrefix, allowInsecure: true })
      coordinators[i] = coordinator
      const registry = new Sirannon({
        driver: betterSqlite3({ encryption: true, sqliteBindingPath: binding ?? undefined }),
        writerPoolSize: 1,
      })
      registries[i] = registry
      const node = new ReplicationNode({
        nodeId,
        clusterId,
        coordinator,
        transport: { host: '127.0.0.1', insecure: true },
        controller: { tickIntervalMs: 100 },
        sessionTtlMs: 3500,
      })
      nodes[i] = node
      await node.start()
      const db = await registry.open(groupId, join(directory, nodeId + '.db'), {
        replicated: true,
        encryption: { key: () => Uint8Array.from(i === 2 && differentKey ? otherKey : key) },
      })
      const engine = await node.attach(db, {
        groupId,
        role: i ? 'replica' : 'primary',
        votingDataBearingNodeIds: ids,
        maxChangeBytes: 4096,
        maxReplicaLagMs: 3000,
      })
      engine.on('replication-error', event => errors.add(nodeId + ' ' + event.operation + ' ' + event.error.message))
      engines[i] = engine
    }
    for (let i = 0; i < ids.length; i++) await openNode(i)
    await until(
      () =>
        engines[0].status().health.canWrite && engines.every(e => e.status().coordinator?.inSyncNodeIds.length === 3),
    )
    const writer = engines[0]
    const survivors = engines.filter(e => e !== writer)
    await writer.execute('CREATE TABLE inventory (id INTEGER PRIMARY KEY, stock INTEGER)', undefined, all)
    await writer.execute('INSERT INTO inventory VALUES (1, 21)', undefined, all)
    operation = 'switch to page replication'
    const pending = await coordinators[0].raiseFeatureLevel({ clusterId, groupId, featureLevel: 6 })
    expect(pending?.pageUpgrade?.id).toBeTruthy()
    if (differentKey) {
      await until(async () => {
        const state = await coordinators[0].getReplicationGroupState(clusterId, groupId)
        return state?.featureLevel === 5 && !state.pageUpgrade && engines.every(e => e.status().health.canRead)
      })
      await writer.execute('UPDATE inventory SET stock = 12 WHERE id = 1', undefined, all)
      for (const engine of engines) expect(await engine.query('SELECT stock FROM inventory')).toEqual([{ stock: 12 }])
      return
    }
    await until(
      async () =>
        (await coordinators[0].getReplicationGroupState(clusterId, groupId))?.featureLevel === 6 &&
        engines.every(e => e.status().health.canRead),
    )
    await writer.execute('CREATE TABLE audit (id INTEGER PRIMARY KEY, stock INTEGER)', undefined, all)
    await writer.execute(
      'CREATE TRIGGER record_stock AFTER UPDATE ON inventory BEGIN INSERT INTO audit(stock) VALUES (NEW.stock); END',
      undefined,
      all,
    )
    await writer.execute('UPDATE inventory SET stock = stock - 4 WHERE id = 1', undefined, all)
    for (const engine of engines) expect(await engine.query('SELECT stock FROM audit')).toEqual([{ stock: 17 }])
    operation = 'migrate the catalogue'
    const catalogue = registries[engines.indexOf(writer)].get(groupId)
    if (!catalogue) throw new Error('The catalogue is closed')
    await catalogue.migrate([
      { version: 1, name: 'labels', up: 'CREATE TABLE labels (id INTEGER PRIMARY KEY, label TEXT)' },
    ])
    await writer.execute(
      'WITH RECURSIVE items(id) AS (SELECT 1 UNION ALL SELECT id+1 FROM items WHERE id<384) INSERT INTO labels SELECT id, hex(zeroblob(720)) FROM items',
      undefined,
      all,
    )
    for (const engine of engines)
      expect(await engine.query('SELECT count(*) AS total, sum(length(label)) AS bytes FROM labels')).toEqual([
        { total: 384, bytes: 384 * 1440 },
      ])
    const writerIndex = engines.indexOf(writer)
    operation = 'accept a device write'
    const batch = wireBatch([deviceChange({ table: 'labels', id: 385, newData: { id: 385, label: 'Fragile' } })])
    await pushLabels(writer, batch, 1)
    for (const engine of engines)
      expect(await engine.query('SELECT label FROM labels WHERE id = 385')).toEqual([{ label: 'Fragile' }])
    const offline = engines.indexOf(survivors[0])
    operation = 'write without ' + ids[offline]
    await stop(offline)
    await writer.execute('UPDATE inventory SET stock = stock + 5 WHERE id = 1', undefined, {
      writeConcern: { level: 'majority', timeoutMs: 8000 },
    })
    operation = 'readmit ' + ids[offline]
    await openNode(offline)
    survivors[0] = engines[offline]
    await until(() =>
      engines.every(e => e.status().health.canRead && e.status().coordinator?.inSyncNodeIds.length === 3),
    )
    await writer.execute('UPDATE inventory SET stock = stock - 5 WHERE id = 1', undefined, all)
    operation = 'replace ' + ids[writerIndex]
    await stop(writerIndex)
    await until(() => {
      const next = survivors.find(e => e.status().health.canWrite)?.status()
      return (
        !!next &&
        survivors.every(e => {
          const status = e.status()
          return (
            status.health.canRead &&
            status.coordinator?.currentPrimary?.nodeId === next.nodeId &&
            status.coordinator.primaryTerm === next.coordinator?.primaryTerm &&
            status.coordinator.inSyncNodeIds.length === survivors.length
          )
        })
      )
    })
    const primary = survivors.find(e => e.status().health.canWrite)
    if (!primary) throw new Error('No primary')
    operation = 'write on ' + primary.status().nodeId
    expect(await primary.query('SELECT stock FROM inventory')).toEqual([{ stock: 17 }])
    await pushLabels(primary, batch, 0)
    expect(await primary.query('SELECT label FROM labels WHERE id = 385')).toEqual([{ label: 'Fragile' }])
    await primary.execute('UPDATE inventory SET stock = stock - 3 WHERE id = 1', undefined, {
      writeConcern: { level: 'majority', timeoutMs: 8000 },
    })
    for (const engine of survivors)
      expect(await engine.query('SELECT stock FROM audit ORDER BY id')).toEqual([
        { stock: 17 },
        { stock: 22 },
        { stock: 17 },
        { stock: 14 },
      ])
    operation = 'restart all three servers'
    await Promise.all(survivors.map(engine => stop(engines.indexOf(engine))))
    for (const engine of survivors) {
      const path = join(directory, ids[engines.indexOf(engine)] + '.db')
      expect(readWithIndependentAegis(path, key, 'PRAGMA integrity_check')).toEqual([{ integrity_check: 'ok' }])
      expect(readWithIndependentAegis(path, key, 'SELECT stock FROM inventory')).toEqual([{ stock: 14 }])
    }
    for (let i = 0; i < ids.length; i++) await openNode(i)
    const restarted = engines[writerIndex]
    await until(() => {
      const preferred = restarted.status()
      return (
        preferred.health.canWrite &&
        engines.every(e => {
          const status = e.status()
          return (
            status.health.canRead &&
            status.coordinator?.currentPrimary?.nodeId === preferred.nodeId &&
            status.coordinator.primaryTerm === preferred.coordinator?.primaryTerm &&
            status.coordinator.inSyncNodeIds.length === engines.length
          )
        })
      )
    })
    for (const engine of engines) expect(await engine.query('SELECT stock FROM inventory')).toEqual([{ stock: 14 }])
    operation = 'write on ' + restarted.status().nodeId + ' after the restart'
    await Promise.all(
      Array.from({ length: 8 }, () =>
        restarted.execute('UPDATE inventory SET stock = stock + 1 WHERE id = 1', undefined, all),
      ),
    )
    for (const engine of engines) expect(await engine.query('SELECT stock FROM inventory')).toEqual([{ stock: 22 }])
    expect([...errors].filter(error => error.includes('page-capture') || error.includes('install-pages'))).toEqual([])
  } catch (error) {
    throw new Error(
      operation +
        ': ' +
        String(error) +
        ' ' +
        [...errors].join(', ') +
        ' ' +
        JSON.stringify(
          engines.map(e => [e.status().nodeId, e.status().health, e.status().coordinator]),
          (_, v) => (typeof v === 'bigint' ? String(v) : v),
        ),
      { cause: error },
    )
  } finally {
    await Promise.allSettled(nodes.map((_, i) => stop(i)))
    if (!external) await cleanupRunResources(prefix)
    await rm(directory, { force: true, recursive: true })
  }
}
