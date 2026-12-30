import { randomUUID } from 'node:crypto'
import net from 'node:net'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { expect } from 'vitest'
import { NoSafePrimaryError } from '../../replication/errors.js'
import { type FaultProxy, startFaultProxy } from '../e2e/lib/fault-proxy.js'
import { loopbackEndpoint } from '../e2e/lib/loopback.js'
import { closeListener, listenOnLoopback } from '../e2e/lib/tcp-relay.js'
import { EtcdOracle } from './etcd-oracle.js'
import { clusterId, ids, pageCluster, preferredVoter } from './page-cluster.js'
import { readRowsInSeparateProcess } from './read-rows.js'

export const all = { writeConcern: { level: 'all', timeoutMs: 8000 } } as const
export const majority = { writeConcern: { level: 'majority', timeoutMs: 8000 } } as const
export const local = { writeConcern: { level: 'local' } } as const
export const INSERT_ITEM = 'INSERT INTO items (label) VALUES (?)'
export const LAPSED_SESSION_MS = 4500
export const UNCONFIRMED = ['unconfirmed-1', 'unconfirmed-2', 'unconfirmed-3', 'unconfirmed-4', 'unconfirmed-5']

export type Cluster = ReturnType<typeof pageCluster>
export type FeatureLevel = Parameters<Cluster['openNode']>[1]

export function groupPreferring(voter: string, voters = ids): string {
  for (let i = 0; i < 100; i++) if (preferredVoter(`orders-${i}`, voters) === voter) return `orders-${i}`
  throw new Error(`No group ID prefers ${voter}`)
}

export async function proxiedNode(cluster: Cluster, i: number): Promise<FaultProxy> {
  const server = net.createServer()
  const port = await listenOnLoopback(server)
  await closeListener(server)
  const link = await startFaultProxy(port)
  cluster.route(i, port, loopbackEndpoint(link.port))
  return link
}

export async function seedGroup(
  cluster: Cluster,
  directory: string,
  groupId: string,
  featureLevel: FeatureLevel,
  voters = ids,
) {
  const { registry } = await cluster.startNode(0)
  const source = await registry.open(groupId, join(directory, `${voters[0]}.db`))
  await source.execute('CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)')
  await source.watch('items')
  await cluster.stop(0)
  await cluster.openNode(0, featureLevel)
  for (let i = 1; i < voters.length; i++) await cluster.openNode(i)
}

export function labelsIn(directory: string, nodeId: string): string[] {
  const rows = readRowsInSeparateProcess(join(directory, `${nodeId}.db`), 'SELECT label FROM items ORDER BY id')
  return rows.map(row => {
    if (typeof row !== 'object' || row === null || !('label' in row)) throw new TypeError('A row lacks its label')
    return String(row.label)
  })
}

export function writerOf(cluster: Cluster, candidates: number[]): number | undefined {
  return candidates.find(i => cluster.engines[i]?.status().health.canWrite)
}

export async function writerAmong(cluster: Cluster, candidates: number[]): Promise<number> {
  await cluster.until(() => writerOf(cluster, candidates) !== undefined)
  const writer = writerOf(cluster, candidates)
  if (writer === undefined) throw new Error('The group has no writer')
  return writer
}

export async function saveAtMajority(cluster: Cluster, label: string) {
  await cluster.until(async () => {
    const writer = writerOf(cluster, [...cluster.engines.keys()])
    if (writer === undefined) return false
    return cluster.engines[writer].execute(INSERT_ITEM, [label], majority).then(
      () => true,
      () => false,
    )
  })
}

export function unsafeReportsOf(cluster: Cluster, i: number): string[] {
  const reports: string[] = []
  cluster.engines[i].on('replication-error', event => {
    if (event.error instanceof NoSafePrimaryError) reports.push(`${event.error.code} ${event.operation}`)
  })
  return reports
}

export async function stopAll(cluster: Cluster) {
  await Promise.allSettled(cluster.nodes.map((_, i) => cluster.stop(i)))
}

export async function everyCopyInSync(cluster: Cluster) {
  await cluster.until(() =>
    cluster.engines.every(engine => {
      const { health, coordinator } = engine.status()
      return health.canRead && coordinator?.inSyncNodeIds.length === cluster.engines.length
    }),
  )
}

export function expectConfirmedThenAfter(directory: string, confirmed: string[], voters = ids) {
  for (const nodeId of voters) {
    const labels = labelsIn(directory, nodeId)
    expect(labels.slice(0, confirmed.length)).toEqual(confirmed)
    expect(labels.slice(confirmed.length).every(label => label === 'after')).toBe(true)
    expect(labels.length).toBeGreaterThan(confirmed.length)
  }
}

interface FormerPrimaryOptions {
  startsSecondTerm: boolean
  unconfirmed?: readonly string[]
  featureLevel?: FeatureLevel
  keyPrefix?: string
  driver?: Cluster['drivers'][number]
  confirmsAfterLoss?: boolean
  beforeLoss?: (cluster: Cluster, groupId: string) => Promise<string[]>
}

export async function stopFormerPrimaryWithUnconfirmedWrites(
  directory: string,
  hosts: string[],
  {
    startsSecondTerm,
    unconfirmed = UNCONFIRMED.slice(0, 1),
    featureLevel = 6,
    keyPrefix = randomUUID(),
    driver,
    confirmsAfterLoss = true,
    beforeLoss = async () => [],
  }: FormerPrimaryOptions,
) {
  const groupId = groupPreferring(ids[0])
  const cluster = pageCluster(hosts, keyPrefix, groupId, directory)
  const { coordinators, engines, openNode, stop, until } = cluster
  if (driver) cluster.drivers.fill(driver)
  const link = await proxiedNode(cluster, 0)
  try {
    await seedGroup(cluster, directory, groupId, featureLevel)
    await everyCopyInSync(cluster)
    await engines[0].execute(INSERT_ITEM, ['shared'], all)
    const confirmed = ['shared', ...(await beforeLoss(cluster, groupId))]
    link.refuse(true)
    link.cut()
    for (const label of unconfirmed) await engines[0].execute(INSERT_ITEM, [label], local)
    await stop(0)

    const promoted = await writerAmong(cluster, [1, 2])
    const other = 3 - promoted
    async function confirm(label: string) {
      await engines[promoted].execute(INSERT_ITEM, [label], majority)
      confirmed.push(label)
    }
    if (confirmsAfterLoss) for (const label of ['confirmed-1', 'confirmed-2', 'confirmed-3']) await confirm(label)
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
    link.refuse(false)
    return { cluster, groupId, link, promoted, other, confirmed }
  } catch (error) {
    await stopAll(cluster)
    await link.close()
    throw error
  }
}

export async function returnFormerPrimary(directory: string, hosts: string[], options: FormerPrimaryOptions) {
  const stopped = await stopFormerPrimaryWithUnconfirmedWrites(directory, hosts, options)
  const { cluster, link, promoted, other } = stopped
  try {
    for (const i of [promoted, 0, other]) await cluster.openNode(i)
    return stopped
  } catch (error) {
    await stopAll(cluster)
    await link.close()
    throw error
  }
}

export async function promoteVoterBehindDurabilityPoint(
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
    await seedGroup(cluster, directory, groupId, 6)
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
    expect(labelsIn(directory, ids[0])).toEqual(['shared'])
    link.refuse(false)
    return { cluster, link, oracle, previousPoint: before.durabilityPointSeq }
  } catch (error) {
    await stopAll(cluster)
    await link.close()
    throw error
  }
}
