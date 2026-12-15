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
import { ReplicationPool } from '../../replication/replication-pool.js'
import { cleanupRunResources, failoverRunPrefix, startEtcdCluster, waitForEtcdHealthy } from './docker.js'
import { EtcdOracle } from './etcd-oracle.js'

const ids = ['treasury-east', 'treasury-north', 'treasury-west']
const east = 0
const north = 1
const west = 2
const cluster = 'treasury'
const ledgers = ['payroll', 'invoices', 'refunds', 'payouts', 'credits', 'disputes']
const all = { writeConcern: { level: 'all', timeoutMs: 10000 } } as const
const namespace = `graceful-stop-${randomUUID()}`
const dockerPrefix = failoverRunPrefix()
const reported: string[] = []
let directory = ''
let endpoints: string[] = []
let dockerStarted = false

interface Voter {
  node: ReplicationNode
  pool: ReplicationPool
  close: () => Promise<void>
}

function path(index: number, ledger: string): string {
  return join(directory, `${ids[index]}-${ledger}.sqlite`)
}

function entries(index: number, ledger: string) {
  const db = new DatabaseSync(path(index, ledger), { readOnly: true })
  try {
    return db.prepare('SELECT id, amount FROM entries ORDER BY id').all()
  } finally {
    db.close()
  }
}

function oracle(ledger: string): EtcdOracle {
  return new EtcdOracle(endpoints, namespace, cluster, ledger)
}

async function until(check: () => boolean | Promise<boolean>, description: string, timeout = 60000) {
  const end = Date.now() + timeout
  do {
    if (await check()) return
    await delay(50)
  } while (Date.now() < end)
  throw new Error(`${description} ${JSON.stringify(reported.slice(-20))}`)
}

async function openVoter(
  index: number,
  { catalogue = ledgers, maxOpen = ledgers.length + 2, controller = true } = {},
): Promise<Voter> {
  const coordinator = createEtcdCoordinator({ hosts: endpoints, keyPrefix: namespace, allowInsecure: true })
  const registry = new Sirannon({ driver: nodeSqlite() })
  const node = new ReplicationNode({
    nodeId: ids[index],
    clusterId: cluster,
    coordinator,
    transport: { host: '127.0.0.1', insecure: true },
    sessionTtlMs: 3000,
    onError: error => reported.push(`${ids[index]}: ${error.message}`),
    controller: { enabled: controller, tickIntervalMs: 100 },
  })
  const pool = new ReplicationPool({
    node,
    registry,
    maxOpen,
    idleTimeoutMs: 200,
    resolve: ledger =>
      catalogue.includes(ledger)
        ? {
            path: path(index, ledger),
            replication: { role: index === east ? 'primary' : 'replica', votingDataBearingNodeIds: ids },
          }
        : undefined,
  })
  await pool.start()
  return {
    node,
    pool,
    close: async () => {
      await pool.stop()
      await node.stop()
      await registry.shutdown()
      await coordinator.close()
    },
  }
}

async function record(voters: Voter[], ledger: string, sql: string, params: unknown[] = []): Promise<void> {
  const end = Date.now() + 60000
  for (;;) {
    const owner = voters[0].pool.groupState(ledger)?.currentPrimary?.nodeId
    const index = owner ? ids.indexOf(owner) : east
    try {
      await voters[index].pool.withDatabase(ledger, async (_, db) => {
        await db.execute(sql, params, all)
      })
      return
    } catch (error) {
      if (Date.now() > end) throw error
      await delay(100)
    }
  }
}

async function primaries(): Promise<(string | undefined)[]> {
  return Promise.all(ledgers.map(async ledger => (await oracle(ledger).group())?.currentPrimary?.nodeId))
}

describe('voters that stop their pools while the rest of the cluster keeps serving', () => {
  beforeAll(async () => {
    directory = await mkdtemp(join(tmpdir(), 'graceful-stop-'))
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

  it('retries a replica that had no space when the primary first asked it to join', async () => {
    const accounts = ['deposits', 'withdrawals']
    const voters = await Promise.all(
      ids.map((_, index) =>
        openVoter(index, { catalogue: accounts, maxOpen: index === north ? 1 : 2, controller: false }),
      ),
    )
    try {
      const first = await voters[east].pool.acquire(accounts[0])
      try {
        await until(
          () => first.engine.status().coordinator?.inSyncNodeIds.length === 3,
          'Every voter must hold the first ledger',
        )
        await voters[east].pool.withDatabase(accounts[1], async engine => {
          await until(
            () => engine.status().coordinator?.inSyncNodeIds.includes(ids[west]) === true,
            'The voter with space must join the second ledger',
          )
          await expect(voters[north].pool.withDatabase(accounts[1], async () => {})).rejects.toMatchObject({
            code: 'WRITE_OVERLOADED',
          })
          first.release()
          await until(
            () => engine.status().coordinator?.inSyncNodeIds.length === 3,
            'The last voter must join without another request',
          )
          expect(voters[north].pool.size).toBe(1)
          await engine.execute('CREATE TABLE entries(id INTEGER PRIMARY KEY, amount INTEGER)', undefined, all)
          await engine.execute('INSERT INTO entries VALUES (1, 320)', undefined, all)
        })
      } finally {
        first.release()
      }
      for (const index of ids.keys()) expect(entries(index, accounts[1])).toEqual([{ id: 1, amount: 320 }])
    } finally {
      await Promise.allSettled(voters.map(voter => voter.close()))
    }
  })

  it('hands every ledger to the voter that keeps serving and returns all of them after a full restart', async () => {
    let voters = [await openVoter(east)]
    voters.push(await openVoter(north), await openVoter(west))
    const stopped = new Set<number>()
    try {
      for (const ledger of ledgers) {
        await record(
          voters,
          ledger,
          'CREATE TABLE IF NOT EXISTS entries(id INTEGER PRIMARY KEY, amount INTEGER NOT NULL)',
        )
        await record(voters, ledger, 'INSERT OR REPLACE INTO entries VALUES (1, ?)', [ledger.length * 100])
      }
      await until(
        () => voters.every(voter => ledgers.every(ledger => voter.pool.groupState(ledger)?.inSyncNodeIds.length === 3)),
        'Every voter must hold every ledger in sync',
      )
      await until(() => voters.every(voter => voter.pool.size === 0), 'Every voter must close its idle ledgers')
      const terms = await Promise.all(ledgers.map(async ledger => (await oracle(ledger).group())?.primaryTerm ?? 0n))

      await voters[north].pool.stop()
      await voters[east].close()
      stopped.add(east)
      await until(
        async () => (await primaries()).every(primary => primary === ids[west]),
        'Every ledger must move to the only voter whose pool keeps serving',
        30000,
      )
      for (const [position, ledger] of ledgers.entries()) {
        const later = (await oracle(ledger).primaryHistory()).filter(entry => entry.primaryTerm > terms[position])
        expect(later.map(entry => entry.nodeId)).not.toContain(ids[north])
      }

      await Promise.all([voters[north].close(), voters[west].close()])
      stopped.add(north).add(west)
      voters = await Promise.all(ids.map((_, index) => openVoter(index)))
      stopped.clear()
      for (const ledger of ledgers) await record(voters, ledger, 'INSERT OR REPLACE INTO entries VALUES (2, 75)')
      for (const ledger of ledgers) {
        expect((await oracle(ledger).group())?.repairingNodeIds).toEqual([])
        for (const index of ids.keys())
          expect(entries(index, ledger)).toEqual([
            { id: 1, amount: ledger.length * 100 },
            { id: 2, amount: 75 },
          ])
      }
    } finally {
      await Promise.allSettled(voters.filter((_, index) => !stopped.has(index)).map(voter => voter.close()))
    }
  }, 300000)
})
