import { spawnSync } from 'node:child_process'
import { randomBytes, randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { expect, it } from 'vitest'
import type { ReplicationEngine } from '../../replication/engine.js'
import { ReplicationPool } from '../../replication/replication-pool.js'
import { authenticateSession, DATABASE_ID, deviceChange, push, wireBatch } from '../e2e/device-sync-server/harness.js'
import { listenOnLoopback } from '../e2e/lib/listening-server.js'
import { readWithIndependentAegis } from '../helpers/independent-aegis.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { cleanupRunResources, failoverRunPrefix, startEtcdCluster } from './docker.js'
import { clusterId, ids, pageCluster } from './page-cluster.js'

const binding = builtSirannonSqliteBindingPath()
const all = { writeConcern: { level: 'all', timeoutMs: 8000 } } as const
const groupId = DATABASE_ID

it.skipIf(!binding)('keeps confirmed writes after failover and a crash with a voter offline', () => exercise(replicate))

it.skipIf(!binding)('continues to replicate rows when a different key prevents the upgrade', () =>
  exercise((directory, hosts) => replicate(directory, hosts, true)),
)

it.skipIf(!binding)('reopens idle databases at the last confirmed page after a promotion', () => exercise(reopen))

async function exercise(test: (directory: string, hosts: string[]) => Promise<void>) {
  const directory = await mkdtemp(join(tmpdir(), 'page-replication-'))
  const prefix = failoverRunPrefix()
  const external = process.env.SIRANNON_ETCD_ENDPOINT
  try {
    const hosts = external ? [external] : (await startEtcdCluster(prefix)).endpoints
    await test(directory, hosts)
  } finally {
    if (!external) await cleanupRunResources(prefix)
    await rm(directory, { force: true, recursive: true })
  }
}

async function reopen(directory: string, hosts: string[]) {
  const key = randomBytes(32)
  const { startNode, stop, nodes, coordinators, until } = pageCluster(hosts, randomUUID(), groupId, directory, key)
  const pools: ReplicationPool[] = []
  try {
    for (let i = 0; i < ids.length; i++) {
      const { node, registry, nodeId } = await startNode(i)
      const pool = new ReplicationPool({
        node,
        registry,
        maxOpen: 1,
        idleTimeoutMs: 200,
        resolve: async id =>
          id !== groupId
            ? undefined
            : {
                path: join(directory, `${nodeId}.db`),
                options: {
                  encryption: { key: () => Uint8Array.from(key) },
                  connectionSettings: { secureDelete: 'fast' },
                },
                replication: { role: i ? 'replica' : 'primary', votingDataBearingNodeIds: ids },
              },
      })
      pools.push(pool)
      await pool.start()
    }
    await pools[0].withDatabase(groupId, async engine => {
      await until(() => engine.status().health.canWrite && engine.status().coordinator?.inSyncNodeIds.length === 3)
      await engine.execute('CREATE TABLE inventory (id INTEGER PRIMARY KEY, stock INTEGER)', undefined, all)
      await coordinators[0].raiseFeatureLevel({ clusterId, groupId, featureLevel: 6 })
      await until(() => pools[0].groupState(groupId)?.featureLevel === 6 && engine.status().health.canWrite)
      expect(await engine.database.query('PRAGMA secure_delete')).toEqual([{ secure_delete: 2 }])
      await engine.execute('INSERT INTO inventory VALUES (1, 21)', undefined, all)
    })
    await until(() => pools.every(pool => pool.size === 0))
    await pools[0].withDatabase(groupId, async engine => {
      await until(() => engine.status().health.canWrite)
      await engine.execute('UPDATE inventory SET stock = stock - 4 WHERE id = 1', undefined, all)
    })
    await until(() => pools.every(pool => pool.size === 0))
    await nodes[0].setDraining(true)
    await until(() => pools[1].groupState(groupId)?.currentPrimary?.nodeId === ids[1])
    await pools[1].withDatabase(groupId, async engine => {
      await until(() => engine.status().health.canWrite)
      expect(await engine.query('SELECT stock FROM inventory')).toEqual([{ stock: 17 }])
      await engine.execute('UPDATE inventory SET stock = stock + 5 WHERE id = 1', undefined, all)
    })
    await nodes[0].setDraining(false)
    await until(() => pools.every(pool => pool.size === 0))
    for (const id of ids)
      expect(readWithIndependentAegis(join(directory, `${id}.db`), key, 'SELECT stock FROM inventory')).toEqual([
        { stock: 22 },
      ])
  } finally {
    await Promise.allSettled(pools.map(pool => pool.stop()))
    await Promise.allSettled(nodes.map((_, i) => stop(i)))
  }
}

async function replicate(directory: string, hosts: string[], differentKey = false) {
  const keyPrefix = randomUUID()
  const key = randomBytes(32)
  const otherKey = randomBytes(32)
  const { registries, coordinators, nodes, engines, errors, openNode, stop, until } = pageCluster(
    hosts,
    keyPrefix,
    groupId,
    directory,
    key,
    differentKey ? otherKey : key,
  )
  let operation = 'open the group'
  async function pushLabels(node: ReplicationEngine, batch: Record<string, unknown>, applied: number) {
    const registry = registries[engines.indexOf(node)]
    const server = await listenOnLoopback(registry, { acceptDeviceSync: true, authenticate: authenticateSession })
    try {
      const answer = await push(`http://127.0.0.1:${server.listeningPort}`, batch, 1)
      expect([answer.status, answer.body]).toEqual([200, { applied, skipped: 1 - applied, conflicts: 0 }])
    } finally {
      await server.close()
    }
  }
  try {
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
    operation = 'reject writes that would damage the history'
    await expect(writer.execute('DELETE FROM _sirannon_page_commits', undefined, all)).rejects.toMatchObject({
      code: 'FORBIDDEN_SQL',
    })
    const duplicate = 'INSERT INTO inventory VALUES (1, 0)'
    await expect(writer.execute(duplicate, undefined, all)).rejects.toMatchObject({
      code: 'QUERY_ERROR',
      sql: duplicate,
    })
    await expect(
      writer.execute('UPDATE inventory SET stock = ? WHERE id = 1', ['x'.repeat(5000)], all),
    ).rejects.toMatchObject({
      code: 'REPLICATION_ERROR',
    })
    const unchanged = await writer.execute('UPDATE inventory SET stock = 0 WHERE id = 2', undefined, all)
    expect(unchanged.changes).toBe(0)
    for (const engine of engines) {
      expect(await engine.query('SELECT stock FROM inventory')).toEqual([{ stock: 17 }])
      expect(await engine.query('SELECT stock FROM audit')).toEqual([{ stock: 17 }])
    }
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
    operation = `write without ${ids[offline]}`
    await stop(offline)
    await writer.execute('UPDATE inventory SET stock = stock + 5 WHERE id = 1', undefined, {
      writeConcern: { level: 'majority', timeoutMs: 8000 },
    })
    operation = `readmit ${ids[offline]}`
    await openNode(offline)
    survivors[0] = engines[offline]
    await until(() =>
      engines.every(e => e.status().health.canRead && e.status().coordinator?.inSyncNodeIds.length === 3),
    )
    await writer.execute('UPDATE inventory SET stock = stock - 5 WHERE id = 1', undefined, all)
    operation = `replace ${ids[writerIndex]}`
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
    operation = `write on ${primary.status().nodeId}`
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
    operation = 'crash both surviving voters immediately after a majority write'
    await Promise.all(survivors.map(engine => stop(engines.indexOf(engine))))
    const child = fileURLToPath(new URL('./killed-page-writer.ts', import.meta.url))
    const result = spawnSync(process.execPath, ['--import', 'tsx', child, directory, keyPrefix, groupId, ...hosts], {
      input: key,
      timeout: 35000,
      encoding: 'utf8',
    })
    expect(result.error).toBeUndefined()
    expect(result.signal, result.stderr).toBe('SIGKILL')
    for (const [index, nodeId] of ids.entries()) {
      const path = join(directory, `${nodeId}.db`)
      expect(readWithIndependentAegis(path, key, 'PRAGMA integrity_check')).toEqual([{ integrity_check: 'ok' }])
      expect(readWithIndependentAegis(path, key, 'SELECT stock FROM inventory')).toEqual([
        { stock: index === 2 ? 14 : 15 },
      ])
    }
    operation = 'restart all three servers'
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
    for (const engine of engines) expect(await engine.query('SELECT stock FROM inventory')).toEqual([{ stock: 15 }])
    operation = `write on ${restarted.status().nodeId} after the restart`
    await Promise.all(
      Array.from({ length: 8 }, () =>
        restarted.execute('UPDATE inventory SET stock = stock + 1 WHERE id = 1', undefined, all),
      ),
    )
    for (const engine of engines) expect(await engine.query('SELECT stock FROM inventory')).toEqual([{ stock: 23 }])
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
  }
}
