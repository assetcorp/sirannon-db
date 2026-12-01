import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { setTimeout as delay } from 'node:timers/promises'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { Sirannon } from '../../core/sirannon.js'
import { nodeSqlite } from '../../drivers/node/index.js'
import { createEtcdCoordinator } from '../../replication/coordinator/etcd.js'
import { ReplicationNode } from '../../replication/node.js'
import { cleanupRunResources, failoverRunPrefix, startEtcdCluster, waitForEtcdHealthy } from './docker.js'

const ids = ['storage-east', 'storage-north', 'storage-west']
const tenants = ['orders', 'catalogue', 'inventory', 'shipments', 'accounts', 'schedules']
const namespace = 'hosted-groups-' + randomUUID()
const dockerPrefix = failoverRunPrefix()
let directory = ''
let endpoints: string[] = []
let dockerStarted = false
const coordinators: ReturnType<typeof createEtcdCoordinator>[] = []
const registries: Sirannon[] = []
const nodes: ReplicationNode[] = []
const migrations = [
  {
    version: 1,
    name: 'inventory',
    up: 'CREATE TABLE stock(id INTEGER PRIMARY KEY, quantity INTEGER NOT NULL); INSERT INTO stock VALUES (1, 21);',
  },
]
const write = { writeConcern: { level: 'majority', timeoutMs: 10000 } } as const

function rows(index: number, id: string, sql: string) {
  const db = new DatabaseSync(join(directory, ids[index] + '-' + id + '.sqlite'), { readOnly: true })
  try {
    return db.prepare(sql).all()
  } finally {
    db.close()
  }
}
async function until(check: () => boolean, description: string, timeout = 24000) {
  const end = Date.now() + timeout
  do {
    if (check()) return
    await delay(20)
  } while (Date.now() < end)
  throw new Error(description + ' ' + JSON.stringify(nodes.map(n => n.status())))
}
async function open(index: number) {
  const coordinator = createEtcdCoordinator({ hosts: endpoints, keyPrefix: namespace, allowInsecure: true })
  coordinators[index] = coordinator
  const registry = new Sirannon({ driver: nodeSqlite(), migrations })
  registries[index] = registry
  const node = new ReplicationNode({
    nodeId: ids[index],
    clusterId: 'warehouse',
    coordinator,
    transport: { host: '127.0.0.1', insecure: true },
    sessionTtlMs: 3500,
    maxConcurrentSyncs: 2,
    controller: { tickIntervalMs: 100 },
  })
  nodes[index] = node
  await node.start()
  for (const id of tenants) {
    const db = await registry.open(id, join(directory, ids[index] + '-' + id + '.sqlite'), {
      replicated: true,
      connectionIdleTimeout: 100,
    })
    await node.attach(db, {
      groupId: id,
      role: index === 0 ? 'primary' : 'replica',
      votingDataBearingNodeIds: ids,
      batchSize: 8,
      batchIntervalMs: 25,
      maxPendingBatches: 1,
      maxReplicaLagMs: 450,
    })
  }
}
function primary(id: string, excluding = -1): number {
  return nodes.findIndex((node, index) => index !== excluding && node.database(id)?.status().health.canWrite)
}
function synced(id: string) {
  return nodes.every(node => node.database(id)?.status().coordinator?.inSyncNodeIds.length === 3)
}
async function stop(index: number) {
  await nodes[index]?.stop()
  await registries[index]?.shutdown()
  await coordinators[index]?.close()
}
describe('databases on a shared replication node', () => {
  beforeAll(async () => {
    directory = await mkdtemp(join(tmpdir(), 'hosted-databases-'))
    const external = process.env.SIRANNON_ETCD_ENDPOINT
    if (external) endpoints = [external]
    else {
      dockerStarted = true
      const etcd = await startEtcdCluster(dockerPrefix)
      await waitForEtcdHealthy(etcd, 30000)
      endpoints = etcd.endpoints
    }
    for (let i = 0; i < ids.length; i++) await open(i)
    await until(() => tenants.every(synced), 'Every copy must join its in-sync set')
  })
  afterAll(async () => {
    await Promise.allSettled(nodes.map((_, index) => stop(index)))
    if (dockerStarted) await cleanupRunResources(dockerPrefix)
    if (directory) await rm(directory, { force: true, recursive: true })
  })
  it('replicates registry migrations, data backfills, and writes to new tables after a drain', async () => {
    for (const id of tenants)
      for (let i = 0; i < ids.length; i++)
        expect(rows(i, id, 'SELECT id, quantity FROM stock')).toEqual([{ id: 1, quantity: 21 }])
    const id = tenants[0]
    const first = primary(id)
    const db = registries[first].get(id)
    if (!db) throw new Error('Missing primary database')
    const migration = {
      version: 2,
      name: 'receipts',
      up: 'CREATE TABLE receipts (id INTEGER PRIMARY KEY, value INTEGER); INSERT INTO receipts SELECT id, quantity * 2 FROM stock; UPDATE stock SET quantity = 7;',
      down: 'DROP TABLE receipts; UPDATE stock SET quantity = 21;',
    }
    await db.migrate([...migrations, migration])
    await until(
      () => ids.every((_, i) => rows(i, id, 'PRAGMA user_version')[0].user_version === 2),
      'The migration must commit on every database',
    )
    const replica = registries[(first + 1) % 3].get(id)
    await expect(replica?.rollback([...migrations, migration])).rejects.toMatchObject({
      code: expect.stringMatching(/PRIMARY|TOPOLOGY/),
    })
    for (let i = 0; i < ids.length; i++) expect(rows(i, id, 'SELECT * FROM receipts')).toEqual([{ id: 1, value: 42 }])
    await nodes[first].setDraining(true)
    await until(() => tenants.every(id => primary(id, first) >= 0), 'Every group must move off the draining machine')
    const next = registries[primary(id, first)].get(id)
    await next?.transaction(async tx => {
      await tx.execute('INSERT INTO receipts VALUES (2, 84)')
      await next.execute('UPDATE stock SET quantity=14 WHERE id=1')
    }, write)
    await until(
      () => ids.every((_, i) => rows(i, id, 'SELECT value FROM receipts WHERE id=2')[0]?.value === 84),
      'New-table writes must replicate after promotion',
    )
    await nodes[first].setDraining(false)
    await until(() => tenants.every(synced), 'The drained machine must rejoin')
  })
  it('rolls back a partially delivered transaction on failover and restart', async () => {
    const id = tenants[1]
    const old = primary(id)
    const db = registries[old].get(id)
    const engine = nodes[old].database(id)
    if (!db || !engine) throw new Error('Missing primary database')
    await db.execute('CREATE TABLE transfers (id INTEGER PRIMARY KEY)', undefined, write)
    await db.executeBatch(
      'INSERT INTO transfers VALUES (?)',
      Array.from({ length: 25 }, (_, i) => [i]),
      write,
    )
    await until(
      () => ids.every((_, i) => rows(i, id, 'SELECT count(*) AS n FROM transfers')[0].n === 25),
      'All 25 transfers must commit together',
    )
    const committed = engine.getCurrentSeq()
    let settled = false
    const interrupted = db
      .executeBatch(
        'INSERT INTO transfers VALUES (?)',
        Array.from({ length: 1000 }, (_, i) => [i + 25]),
        write,
      )
      .then(
        () => true,
        () => false,
      )
      .finally(() => {
        settled = true
      })
    await until(
      () =>
        engine.status().peers.filter(p => (p.stagedSeq ?? 0n) > committed + 170n && p.lastAckedSeq === committed)
          .length === 2,
      'Both replicas must stage beyond the lag deadline while keeping their committed acknowledgement',
    )
    expect(engine.status().coordinator?.inSyncNodeIds).toHaveLength(3)
    expect(settled).toBe(false)
    for (let i = 0; i < ids.length; i++)
      if (i !== old) expect(rows(i, id, 'SELECT count(*) AS n FROM transfers')).toEqual([{ n: 25 }])
    await stop(old)
    await until(() => primary(id, old) >= 0, 'A survivor must become primary')
    expect(await interrupted).toBe(false)
    for (let i = 0; i < ids.length; i++)
      if (i !== old) expect(rows(i, id, 'SELECT count(*) AS n FROM transfers')).toEqual([{ n: 25 }])
    await open(old)
    await until(() => tenants.every(synced), 'Every group must rejoin after the machine restarts', 48000)
    for (let i = 0; i < ids.length; i++) expect(rows(i, id, 'SELECT count(*) AS n FROM transfers')).toEqual([{ n: 25 }])
  })
})
