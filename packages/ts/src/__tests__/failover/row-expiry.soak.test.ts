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
import { rowExpiry } from '../../row-expiry/index.js'
import { cleanupRunResources, failoverRunPrefix, startEtcdCluster, waitForEtcdHealthy } from './docker.js'

const ids = ['sessions-east', 'sessions-north', 'sessions-west']
const group = 'sessions'
const namespace = `row-expiry-${randomUUID()}`
const dockerPrefix = failoverRunPrefix()
const migrations = [
  { version: 1, name: 'create_sessions', up: 'CREATE TABLE sessions (id INTEGER PRIMARY KEY, expires_at INTEGER)' },
  {
    version: 2,
    name: 'expire_sessions',
    up: "CREATE INDEX sessions_expires_at ON sessions (expires_at); PRAGMA sirannon_expire_rows = 'sessions(expires_at, milliseconds)'",
  },
]
const SESSIONS_RULE = [{ table_name: 'sessions', column_name: 'expires_at', unit: 'milliseconds' }]
const EXPIRED_SESSIONS = 2500
const SURVIVING_SESSIONS = [3002, 3003]
const SWEEP_DEADLINE_MS = 90_000
const CLUSTER_START_DEADLINE_MS = 120_000
const TEST_TIMEOUT_MS = 400_000
const write = { writeConcern: { level: 'majority', timeoutMs: 15000 } } as const
let directory = ''
let endpoints: string[] = []
let dockerStarted = false
const coordinators: ReturnType<typeof createEtcdCoordinator>[] = []
const registries: Sirannon[] = []
const nodes: ReplicationNode[] = []
const stopped = new Set<number>()

function read(index: number, sql: string): Record<string, unknown>[] {
  const db = new DatabaseSync(join(directory, `${ids[index]}.sqlite`), { readOnly: true })
  try {
    return db.prepare(sql).all() as Record<string, unknown>[]
  } catch {
    return []
  } finally {
    db.close()
  }
}
function sessionIds(index: number): number[] {
  return read(index, 'SELECT id FROM sessions ORDER BY id').map(row => Number(row.id))
}
function expiryRules(index: number): Record<string, unknown>[] {
  return read(index, 'SELECT table_name, column_name, unit FROM _sirannon_expiry_rules')
}
async function until(check: () => boolean, description: string, timeout = 30000) {
  const end = Date.now() + timeout
  do {
    if (check()) return
    await delay(50)
  } while (Date.now() < end)
  throw new Error(`${description} ${JSON.stringify(nodes.map(node => node.database(group)?.status().health))}`)
}
function live(): number[] {
  return ids.map((_, index) => index).filter(index => !stopped.has(index))
}
function primaryIndex(): number {
  return live().find(index => nodes[index]?.database(group)?.status().health.canWrite) ?? -1
}

async function open(index: number) {
  const coordinator = createEtcdCoordinator({ hosts: endpoints, keyPrefix: namespace, allowInsecure: true })
  coordinators[index] = coordinator
  const registry = new Sirannon({ driver: nodeSqlite(), migrations, rowExpiry: rowExpiry() })
  registries[index] = registry
  const node = new ReplicationNode({
    nodeId: ids[index],
    clusterId: 'sessions',
    coordinator,
    transport: { host: '127.0.0.1', insecure: true },
    sessionTtlMs: 3000,
    controller: { tickIntervalMs: 100 },
  })
  nodes[index] = node
  await node.start()
  const db = await registry.open(group, join(directory, `${ids[index]}.sqlite`), { replicated: true })
  await node.attach(db, {
    groupId: group,
    role: index === 0 ? 'primary' : 'replica',
    votingDataBearingNodeIds: ids,
    writeForwarding: true,
    batchIntervalMs: 25,
  })
}
async function stop(index: number) {
  stopped.add(index)
  await nodes[index]?.stop()
  await registries[index]?.shutdown()
  await coordinators[index]?.close()
}

describe('row expiry on hosted nodes with a coordinator', () => {
  beforeAll(async () => {
    directory = await mkdtemp(join(tmpdir(), 'row-expiry-coordinated-'))
    const external = process.env.SIRANNON_ETCD_ENDPOINT
    if (external) endpoints = [external]
    else {
      dockerStarted = true
      const etcd = await startEtcdCluster(dockerPrefix)
      await waitForEtcdHealthy(etcd, 30000)
      endpoints = etcd.endpoints
    }
    for (const index of ids.keys()) await open(index)
    await until(
      () => nodes.every(node => node.database(group)?.status().coordinator?.inSyncNodeIds.length === ids.length),
      'every copy in the in-sync set',
      60000,
    )
  }, CLUSTER_START_DEADLINE_MS)
  afterAll(async () => {
    await Promise.allSettled(live().map(index => stop(index)))
    if (dockerStarted) await cleanupRunResources(dockerPrefix)
    if (directory) await rm(directory, { force: true, recursive: true })
  }, CLUSTER_START_DEADLINE_MS)

  it(
    'creates the group at the row expiry level, deletes expired rows on every copy, and deletes on the new primary after failover',
    { timeout: TEST_TIMEOUT_MS },
    async () => {
      for (const index of ids.keys()) expect(expiryRules(index)).toEqual(SESSIONS_RULE)

      const db = registries[0].get(group)
      if (!db) throw new Error('Missing database')
      const now = Date.now()
      const params: unknown[][] = []
      for (let id = 1; id <= EXPIRED_SESSIONS; id++) params.push([id, now - 1000])
      params.push([SURVIVING_SESSIONS[0], now + 3_600_000], [SURVIVING_SESSIONS[1], null])
      await db.executeBatch('INSERT INTO sessions (id, expires_at) VALUES (?, ?)', params, write)
      await until(
        () => ids.every((_, index) => JSON.stringify(sessionIds(index)) === JSON.stringify(SURVIVING_SESSIONS)),
        'every copy to lose its expired rows',
        SWEEP_DEADLINE_MS,
      )

      await stop(0)
      await until(() => primaryIndex() >= 0, 'a new primary', 60000)
      const promoted = registries[primaryIndex()].get(group)
      if (!promoted) throw new Error('Missing promoted database')
      let inserted = false
      for (let attempt = 0; attempt < 50 && !inserted; attempt++) {
        try {
          await promoted.execute(
            'INSERT INTO sessions (id, expires_at) VALUES (?, ?)',
            [4001, Date.now() + 1000],
            write,
          )
          inserted = true
        } catch {
          await delay(200)
        }
      }
      expect(inserted).toBe(true)
      await until(
        () => live().every(index => !sessionIds(index).includes(4001)),
        'the new primary to delete row 4001',
        SWEEP_DEADLINE_MS,
      )
      for (const index of live()) expect(sessionIds(index)).toEqual(SURVIVING_SESSIONS)
    },
  )
})
