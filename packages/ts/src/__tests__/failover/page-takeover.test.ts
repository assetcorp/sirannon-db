import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import net from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { expect, it, vi } from 'vitest'
import type { ChangeEvent } from '../../core/types.js'
import { NoSafePrimaryError } from '../../replication/errors.js'
import { type FaultProxy, startFaultProxy } from '../e2e/lib/fault-proxy.js'
import { loopbackEndpoint } from '../e2e/lib/loopback.js'
import { closeListener, listenOnLoopback } from '../e2e/lib/tcp-relay.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { cleanupRunResources, failoverRunPrefix, startEtcdCluster } from './docker.js'
import { EtcdOracle } from './etcd-oracle.js'
import { saveEtcdBackup, startEtcdFromBackup } from './etcd-restore.js'
import { clusterId, ids, onEtcd, pageCluster, preferredVoter } from './page-cluster.js'
import { readRowsInSeparateProcess } from './read-rows.js'

const binding = builtSirannonSqliteBindingPath()
const externalEtcd = process.env.SIRANNON_ETCD_ENDPOINT
const all = { writeConcern: { level: 'all', timeoutMs: 8000 } } as const
const majority = { writeConcern: { level: 'majority', timeoutMs: 8000 } } as const
const local = { writeConcern: { level: 'local' } } as const
const INSERT_ITEM = 'INSERT INTO items (label) VALUES (?)'
const LAPSED_SESSION_MS = 4500
const SECOND_REPORT_WINDOW_MS = 7000
const UNCONFIRMED = ['unconfirmed-1', 'unconfirmed-2', 'unconfirmed-3', 'unconfirmed-4', 'unconfirmed-5']

type Cluster = ReturnType<typeof pageCluster>

function groupPreferring(voter: string): string {
  for (let i = 0; i < 100; i++) if (preferredVoter(`orders-${i}`) === voter) return `orders-${i}`
  throw new Error(`No group ID prefers ${voter}`)
}

async function proxiedNode(cluster: Cluster, i: number): Promise<FaultProxy> {
  const server = net.createServer()
  const port = await listenOnLoopback(server)
  await closeListener(server)
  const link = await startFaultProxy(port)
  cluster.route(i, port, loopbackEndpoint(link.port))
  return link
}

async function seedGroup(cluster: Cluster, directory: string, groupId: string) {
  const { registry } = await cluster.startNode(0)
  const source = await registry.open(groupId, join(directory, `${ids[0]}.db`))
  await source.execute('CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)')
  await source.watch('items')
  await cluster.stop(0)
  await cluster.openNode(0, 6)
  await cluster.openNode(1)
  await cluster.openNode(2)
}

function labelsIn(directory: string, i: number): string[] {
  const rows = readRowsInSeparateProcess(join(directory, `${ids[i]}.db`), 'SELECT label FROM items ORDER BY id')
  return rows.map(row => {
    if (typeof row !== 'object' || row === null || !('label' in row)) throw new TypeError('A row lacks its label')
    return String(row.label)
  })
}

function writerOf(cluster: Cluster, candidates: number[]): number | undefined {
  return candidates.find(i => cluster.engines[i]?.status().health.canWrite)
}

async function writerAmong(cluster: Cluster, candidates: number[]): Promise<number> {
  await cluster.until(() => writerOf(cluster, candidates) !== undefined)
  const writer = writerOf(cluster, candidates)
  if (writer === undefined) throw new Error('The group has no writer')
  return writer
}

async function saveAtMajority(cluster: Cluster, label: string) {
  await cluster.until(async () => {
    const writer = writerOf(cluster, [0, 1, 2])
    if (writer === undefined) return false
    return cluster.engines[writer].execute(INSERT_ITEM, [label], majority).then(
      () => true,
      () => false,
    )
  })
}

function unsafeReportsOf(cluster: Cluster, i: number): string[] {
  const reports: string[] = []
  cluster.engines[i].on('replication-error', event => {
    if (event.error instanceof NoSafePrimaryError) reports.push(`${event.error.code} ${event.operation}`)
  })
  return reports
}

async function stopAll(cluster: Cluster) {
  await Promise.allSettled(cluster.nodes.map((_, i) => cluster.stop(i)))
}

async function returnFormerPrimary(directory: string, hosts: string[], startsSecondTerm: boolean) {
  const groupId = groupPreferring(ids[0])
  const cluster = pageCluster(hosts, randomUUID(), groupId, directory)
  const { coordinators, engines, openNode, stop, until } = cluster
  const link = await proxiedNode(cluster, 0)
  try {
    await seedGroup(cluster, directory, groupId)
    await until(() => engines.every(engine => engine.status().coordinator?.inSyncNodeIds.length === 3))
    await engines[0].execute(INSERT_ITEM, ['shared'], all)
    link.refuse(true)
    link.cut()
    await engines[0].execute(INSERT_ITEM, [UNCONFIRMED[0]], local)
    await stop(0)

    const promoted = await writerAmong(cluster, [1, 2])
    const other = 3 - promoted
    const confirmed = ['shared']
    async function confirm(label: string) {
      await engines[promoted].execute(INSERT_ITEM, [label], majority)
      confirmed.push(label)
    }
    for (const label of ['confirmed-1', 'confirmed-2', 'confirmed-3']) await confirm(label)
    if (startsSecondTerm) {
      const firstTerm = engines[promoted].status().coordinator?.primaryTerm
      await stop(promoted)
      await openNode(promoted)
      const maintenance = { clusterId, groupId, nodeId: ids[other] }
      await coordinators[other].updateNodeMaintenance({ ...maintenance, draining: true })
      await until(() => engines[promoted].status().health.canWrite)
      await coordinators[other].updateNodeMaintenance({ ...maintenance, draining: false })
      await until(() => engines[promoted].status().coordinator?.inSyncNodeIds.length === 2)
      expect(engines[promoted].status().coordinator?.primaryTerm).not.toBe(firstTerm)
      await confirm('confirmed-in-the-second-term')
    }

    await stop(other)
    await delay(LAPSED_SESSION_MS)
    await stop(promoted)
    await openNode(promoted)
    link.refuse(false)
    await openNode(0)
    await openNode(other)
    return { cluster, groupId, link, promoted, other, confirmed }
  } catch (error) {
    await stopAll(cluster)
    await link.close()
    throw error
  }
}

async function promoteVoterBehindDurabilityPoint(
  directory: string,
  hosts: string[],
  keyPrefix: string,
  groupId: string,
  beforeLoss: () => Promise<void> = async () => {},
) {
  const cluster = pageCluster(hosts, keyPrefix, groupId, directory)
  const { coordinators, engines, stop, until } = cluster
  const oracle = new EtcdOracle(hosts, keyPrefix, clusterId, groupId)
  const link = await proxiedNode(cluster, 0)
  const drain = (i: number, draining: boolean) =>
    coordinators[0].updateNodeMaintenance({ clusterId, groupId, nodeId: ids[i], draining })
  try {
    await seedGroup(cluster, directory, groupId)
    await until(() => engines[1].status().health.canWrite)
    await drain(1, true)
    await drain(0, true)
    await until(() => engines[2].status().health.canWrite)
    await drain(0, false)
    await until(() => !!engines[2].status().coordinator?.inSyncNodeIds.includes(ids[0]))
    await engines[2].execute(INSERT_ITEM, ['shared'], majority)

    link.refuse(true)
    link.cut()
    for (const label of UNCONFIRMED) await engines[2].execute(INSERT_ITEM, [label], local)
    await drain(1, false)
    await until(() => engines[1].status().health.canWrite)
    const before = await oracle.group()
    if (!before) throw new Error('etcd holds no record for the group')
    expect(before.currentPrimary?.nodeId).toBe(ids[1])
    expect(before.inSyncNodeIds).toContain(ids[0])
    await beforeLoss()

    await Promise.all([stop(1), stop(2)])
    await until(() => engines[0].status().health.canWrite)
    expect(labelsIn(directory, 0)).toEqual(['shared'])
    link.refuse(false)
    return { cluster, link, oracle, previousPoint: before.durabilityPointSeq }
  } catch (error) {
    await stopAll(cluster)
    await link.close()
    throw error
  }
}

it.skipIf(!binding)(
  'returns to service with every confirmed write after a former primary with an unconfirmed write rejoins a later term',
  () =>
    onEtcd(async (directory, hosts) => {
      const { cluster, link, confirmed } = await returnFormerPrimary(directory, hosts, true)
      try {
        await saveAtMajority(cluster, 'after')
        await cluster.until(() =>
          cluster.engines.every(
            engine => engine.status().health.canRead && engine.status().coordinator?.inSyncNodeIds.length === 3,
          ),
        )
      } finally {
        await stopAll(cluster)
        await link.close()
      }
      for (const i of [0, 1, 2]) {
        const labels = labelsIn(directory, i)
        expect(labels.slice(0, confirmed.length)).toEqual(confirmed)
        expect(labels.slice(confirmed.length).every(label => label === 'after')).toBe(true)
        expect(labels.length).toBeGreaterThan(confirmed.length)
      }
    }),
)

it.skipIf(!binding)(
  'accepts no write and reports NO_SAFE_PRIMARY once from each voter that cannot prove that it holds every confirmed write',
  () =>
    onEtcd(async (directory, hosts) => {
      const { cluster, groupId, link, other, confirmed } = await returnFormerPrimary(directory, hosts, false)
      try {
        const reports = [unsafeReportsOf(cluster, 0), unsafeReportsOf(cluster, other)]
        await cluster.until(() => reports.every(entries => entries.length > 0))
        const version = (await cluster.coordinators[0].getReplicationGroupState(clusterId, groupId))?.version
        await delay(SECOND_REPORT_WINDOW_MS)
        expect((await cluster.coordinators[0].getReplicationGroupState(clusterId, groupId))?.version).toBe(version)
        expect(reports).toEqual([['NO_SAFE_PRIMARY takeover'], ['NO_SAFE_PRIMARY takeover']])
        expect(writerOf(cluster, [0, 1, 2])).toBeUndefined()
      } finally {
        await stopAll(cluster)
        await link.close()
      }
      expect(labelsIn(directory, other)).toEqual(confirmed)
    }),
)

it.skipIf(!binding)(
  'promotes an in-sync voter that lacks unconfirmed writes and gives its subscribers sequences above the previous durability point',
  () =>
    onEtcd(async (directory, hosts) => {
      const { cluster, link, oracle, previousPoint } = await promoteVoterBehindDurabilityPoint(
        directory,
        hosts,
        randomUUID(),
        groupPreferring(ids[1]),
      )
      const { engines, openNode, until } = cluster
      const written = ['after-1', 'after-2']
      try {
        expect((await oracle.group())?.durabilityPointSeq).toBeLessThan(previousPoint)
        await openNode(2)
        await openNode(1)
        await until(
          () =>
            engines[1].status().health.canWrite &&
            engines.every(
              engine => engine.status().health.canRead && engine.status().coordinator?.inSyncNodeIds.length === 3,
            ),
        )
        const seen = new Map<number, ChangeEvent[]>()
        for (const i of [0, 1, 2]) {
          const events: ChangeEvent[] = []
          seen.set(i, events)
          await engines[i].database.watch('items')
          engines[i].database.on('items').subscribe(event => events.push(event))
        }
        for (const label of written) await engines[1].execute(INSERT_ITEM, [label], all)
        const rows = ['shared', ...written].map((label, i) => ({ id: i + 1, label }))
        await vi.waitFor(
          () => {
            const received = [...seen].map(([i, events]) => ({ i, rows: events.map(event => event.row) }))
            expect(received).toEqual([0, 1, 2].map(i => ({ i, rows })))
          },
          { timeout: 15_000 },
        )
        for (const events of seen.values()) expect(events.slice(1).every(event => event.seq > previousPoint)).toBe(true)
      } finally {
        await stopAll(cluster)
        await link.close()
      }
      for (const i of [0, 1, 2]) expect(labelsIn(directory, i)).toEqual(['shared', ...written])
    }),
)

it.skipIf(!binding || externalEtcd)(
  'keeps a former primary out of duty when an operator restores an etcd backup from before a later term confirmed writes',
  async () => {
    const directory = await mkdtemp(join(tmpdir(), 'page-takeover-'))
    const prefix = failoverRunPrefix()
    const keyPrefix = randomUUID()
    const groupId = groupPreferring(ids[1])
    const confirmed = ['shared', 'confirmed-1', 'confirmed-2']
    try {
      const etcd = await startEtcdCluster(prefix)
      let backup = ''
      const { cluster, link } = await promoteVoterBehindDurabilityPoint(
        directory,
        etcd.endpoints,
        keyPrefix,
        groupId,
        async () => {
          backup = await saveEtcdBackup(etcd, directory)
        },
      )
      try {
        await cluster.openNode(2)
        await cluster.until(() => !!cluster.engines[0].status().coordinator?.inSyncNodeIds.includes(ids[2]))
        for (const label of confirmed.slice(1)) await cluster.engines[0].execute(INSERT_ITEM, [label], majority)
      } finally {
        await stopAll(cluster)
        await link.close()
      }

      const restored = pageCluster([await startEtcdFromBackup(prefix, backup)], keyPrefix, groupId, directory)
      await delay(LAPSED_SESSION_MS)
      try {
        for (const i of [1, 0, 2]) await restored.openNode(i)
        const reports = [unsafeReportsOf(restored, 0), unsafeReportsOf(restored, 2)]
        await restored.until(() => {
          expect(writerOf(restored, [0, 1, 2])).toBeUndefined()
          return reports.every(entries => entries.length > 0)
        })
        expect(reports).toEqual([['NO_SAFE_PRIMARY takeover'], ['NO_SAFE_PRIMARY takeover']])
      } finally {
        await stopAll(restored)
      }
      for (const i of [0, 2]) expect(labelsIn(directory, i)).toEqual(confirmed)
    } finally {
      await cleanupRunResources(prefix)
      await rm(directory, { force: true, recursive: true })
    }
  },
)
