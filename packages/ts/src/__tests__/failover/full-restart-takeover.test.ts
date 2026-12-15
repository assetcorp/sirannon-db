import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { setTimeout as delay } from 'node:timers/promises'
import { Etcd3 } from 'etcd3'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import type { Database } from '../../core/database.js'
import { Sirannon } from '../../core/sirannon.js'
import { nodeSqlite } from '../../drivers/node/index.js'
import { createEtcdCoordinator } from '../../replication/coordinator/etcd.js'
import { ReplicationNode } from '../../replication/node.js'
import { cleanupRunResources, failoverRunPrefix, startEtcdCluster, waitForEtcdHealthy } from './docker.js'
import { EtcdOracle } from './etcd-oracle.js'

const ids = ['ledger-east', 'ledger-north', 'ledger-west']
const east = 0
const north = 1
const west = 2
const majority = { writeConcern: { level: 'majority', timeoutMs: 10000 } } as const
const namespace = 'full-restart-takeover-' + randomUUID()
const dockerPrefix = failoverRunPrefix()
let directory = ''
let endpoints: string[] = []
let dockerStarted = false

interface Copy {
  db: Database
  node: ReplicationNode
  close: () => Promise<void>
}

function path(cluster: string, index: number): string {
  return join(directory, cluster + '-' + ids[index] + '.sqlite')
}

function invoices(cluster: string, index: number) {
  const db = new DatabaseSync(path(cluster, index), { readOnly: true })
  try {
    return db.prepare('SELECT id, amount FROM invoices ORDER BY id').all()
  } finally {
    db.close()
  }
}

const watched: Copy[] = []
const reported: string[] = []

async function until(check: () => boolean | Promise<boolean>, description: string, timeout = 90000) {
  const end = Date.now() + timeout
  do {
    if (await check()) return
    await delay(50)
  } while (Date.now() < end)
  const statuses = watched.map(copy => copy.node.database('invoices')?.status())
  throw new Error(
    description +
      ' ' +
      JSON.stringify({ statuses, reported: reported.slice(-20) }, (_, value) =>
        typeof value === 'bigint' ? String(value) : value,
      ),
  )
}

async function openCopy(cluster: string, index: number): Promise<Copy> {
  const coordinator = createEtcdCoordinator({ hosts: endpoints, keyPrefix: namespace, allowInsecure: true })
  const registry = new Sirannon({ driver: nodeSqlite() })
  const node = new ReplicationNode({
    nodeId: ids[index],
    clusterId: cluster,
    coordinator,
    transport: { host: '127.0.0.1', insecure: true },
    sessionTtlMs: 3000,
    onError: error => reported.push(ids[index] + ': ' + error.message),
    controller: { tickIntervalMs: 100 },
  })
  await node.start()
  const db = await registry.open('invoices', path(cluster, index), { replicated: true })
  await node.attach(db, {
    groupId: 'invoices',
    role: index === east ? 'primary' : 'replica',
    votingDataBearingNodeIds: ids,
    maxReplicaLagMs: 1500,
  })
  const copy = {
    db,
    node,
    close: async () => {
      await node.stop()
      await registry.shutdown()
      await coordinator.close()
    },
  }
  watched[index] = copy
  return copy
}

async function openCluster(cluster: string): Promise<Copy[]> {
  const primary = await openCopy(cluster, east)
  return [primary, await openCopy(cluster, north), await openCopy(cluster, west)]
}

function writer(copies: Copy[]): Copy | undefined {
  return copies.find(copy => copy.node.database('invoices')?.status().health.canWrite)
}

function inSyncCount(copy: Copy): number {
  return copy.node.database('invoices')?.status().coordinator?.inSyncNodeIds.length ?? 0
}

async function promoteWithoutRecording(cluster: string, displaced: string, removed: string[]): Promise<bigint> {
  const client = new Etcd3({ hosts: endpoints })
  try {
    const key = namespace + '/clusters/' + encodeURIComponent(cluster) + '/groups/invoices'
    const stored = await client.get(key).string()
    if (!stored) throw new Error('The group has no coordinator record')
    const record = JSON.parse(stored)
    const term = BigInt(record.primaryTerm) + 1n
    const inSync = record.inSyncNodeIds.filter((id: string) => id !== displaced && !removed.includes(id))
    const promoted = {
      ...record,
      currentPrimary: { nodeId: ids[north] },
      primaryTerm: String(term),
      durabilityPointSeq: '0',
      inSyncNodeIds: inSync,
      ...(inSync.length >= 2 ? { inSyncMajorityTerm: String(term) } : {}),
      updatedAtMs: Date.now(),
    }
    await client.put(key).value(JSON.stringify(promoted))
    return term
  } finally {
    client.close()
  }
}

describe('a group whose new primary stopped before it recorded its term while every voter restarted', () => {
  beforeAll(async () => {
    directory = await mkdtemp(join(tmpdir(), 'full-restart-takeover-'))
    const external = process.env.SIRANNON_ETCD_ENDPOINT
    if (external) endpoints = [external]
    else {
      dockerStarted = true
      const etcd = await startEtcdCluster(dockerPrefix)
      await waitForEtcdHealthy(etcd, 30000)
      endpoints = etcd.endpoints
    }
  })
  afterAll(async () => {
    if (dockerStarted) await cleanupRunResources(dockerPrefix)
    if (directory) await rm(directory, { force: true, recursive: true })
  })

  it('returns to service with every acknowledged invoice and accepts new writes', async () => {
    const cluster = 'receivables'
    let copies = await openCluster(cluster)
    try {
      await until(() => copies.every(copy => inSyncCount(copy) === 3), 'Every copy must join the in-sync set')
      const primary = copies[east].db
      await primary.execute(
        'CREATE TABLE invoices(id INTEGER PRIMARY KEY, amount INTEGER NOT NULL)',
        undefined,
        majority,
      )
      const acknowledged = [
        { id: 7101, amount: 4200 },
        { id: 7102, amount: 1750 },
        { id: 7103, amount: 98000 },
      ]
      for (const row of acknowledged)
        await primary.execute('INSERT INTO invoices VALUES (?, ?)', [row.id, row.amount], majority)
      await until(() => copies.every(copy => inSyncCount(copy) === 3), 'Every copy must hold every invoice')
      await Promise.all(copies.map(copy => copy.close()))
      copies = []
      const stuckTerm = await promoteWithoutRecording(cluster, ids[east], [])

      copies = await Promise.all(ids.map((_, index) => openCopy(cluster, index)))
      await until(() => writer(copies) !== undefined, 'A voter must take over the stuck group')
      const serving = writer(copies)
      if (!serving) throw new Error('No copy accepts writes')
      const oracle = new EtcdOracle(endpoints, namespace, cluster, 'invoices')
      const history = await oracle.primaryHistory()
      expect(history.at(-1)?.primaryTerm).toBeGreaterThan(stuckTerm)
      expect(history.at(-1)?.nodeId).not.toBe(ids[north])
      await serving.db.execute('INSERT INTO invoices VALUES (?, ?)', [7104, 310], majority)
      const expected = [...acknowledged, { id: 7104, amount: 310 }]
      await until(() => copies.every(copy => inSyncCount(copy) === 3), 'Every copy must rejoin the new primary', 120000)
      for (const index of ids.keys()) expect(invoices(cluster, index)).toEqual(expected)
    } finally {
      await Promise.all(copies.map(copy => copy.close()))
    }
  }, 300000)

  it('hands the group to the voter that holds an acknowledged invoice that another voter lacks', async () => {
    const cluster = 'payables'
    let copies = await openCluster(cluster)
    try {
      await until(() => copies.every(copy => inSyncCount(copy) === 3), 'Every copy must join the in-sync set')
      const primary = copies[east].db
      await primary.execute(
        'CREATE TABLE invoices(id INTEGER PRIMARY KEY, amount INTEGER NOT NULL)',
        undefined,
        majority,
      )
      await primary.execute('INSERT INTO invoices VALUES (?, ?)', [8801, 12500], majority)
      await until(() => copies.every(copy => inSyncCount(copy) === 3), 'Every copy must hold the first invoice')
      await copies[west].close()
      await until(() => inSyncCount(copies[east]) === 2, 'The primary must drop the stopped copy from its in-sync set')
      await primary.execute('INSERT INTO invoices VALUES (?, ?)', [8802, 64000], majority)
      await Promise.all([copies[east].close(), copies[north].close()])
      copies = []
      expect(invoices(cluster, west)).toEqual([{ id: 8801, amount: 12500 }])
      const stuckTerm = await promoteWithoutRecording(cluster, ids[east], [ids[west]])

      copies = await Promise.all(ids.map((_, index) => openCopy(cluster, index)))
      await until(() => writer(copies) !== undefined, 'A voter must take over the stuck group')
      const oracle = new EtcdOracle(endpoints, namespace, cluster, 'invoices')
      const takeover = (await oracle.primaryHistory()).find(entry => entry.primaryTerm > stuckTerm)
      expect(takeover?.nodeId).toBe(ids[east])
      const expected = [
        { id: 8801, amount: 12500 },
        { id: 8802, amount: 64000 },
      ]
      await until(() => copies.every(copy => inSyncCount(copy) === 3), 'Every copy must rejoin the new primary', 120000)
      for (const index of ids.keys()) expect(invoices(cluster, index)).toEqual(expected)
    } finally {
      await Promise.all(copies.map(copy => copy.close()))
    }
  }, 300000)
})
