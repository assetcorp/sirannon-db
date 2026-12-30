import { randomUUID } from 'node:crypto'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { InterceptingCall, type Interceptor, status } from '@grpc/grpc-js'
import type { ITxnRequest } from 'etcd3'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { Sirannon } from '../../core/sirannon.js'
import { betterSqlite3 } from '../../drivers/better-sqlite3/index.js'
import type { EtcdClusterCoordinator } from '../../replication/coordinator/etcd.js'
import type { ReplicationEngine } from '../../replication/engine.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { EtcdOracle } from './etcd-oracle.js'
import { clusterId, ids, onEtcd, pageCluster, preferredVoter } from './page-cluster.js'
import { readRowsInSeparateProcess } from './read-rows.js'

const groupId = 'parcels'
const all = { writeConcern: { level: 'all', timeoutMs: 15_000 } } as const
const earlierRelease = 'harbour'
const pageHistory = "SELECT count(*) AS tables FROM sqlite_schema WHERE name = '_sirannon_page_commits'"

type Cluster = ReturnType<typeof pageCluster>
type RowReplicationWarning = Error & { code?: string }

const warnings: RowReplicationWarning[] = []

function keepWarning(warning: RowReplicationWarning): void {
  if (warning.code === 'SIRANNON_ROW_REPLICATION') warnings.push(warning)
}

beforeEach(() => {
  warnings.length = 0
  process.on('warning', keepWarning)
})

afterEach(() => {
  process.off('warning', keepWarning)
})

function readFile(directory: string, i: number, sql: string) {
  return readRowsInSeparateProcess(join(directory, `${ids[i]}.db`), sql)
}

async function closeCluster({ nodes, stop }: Cluster): Promise<void> {
  await Promise.allSettled(nodes.map((_, i) => stop(i)))
}

function writer(engines: ReplicationEngine[]): ReplicationEngine | undefined {
  return engines.find(engine => engine.status().health.canWrite)
}

async function replicatesToEveryFile({ engines, until }: Cluster, directory: string): Promise<void> {
  await until(
    () =>
      writer(engines)?.nodeId === preferredVoter(groupId) &&
      engines.every(engine => engine.status().coordinator?.inSyncNodeIds.length === ids.length),
  )
  await writer(engines)?.execute('CREATE TABLE parcels (id INTEGER PRIMARY KEY, status TEXT)', undefined, all)
  await writer(engines)?.execute("INSERT INTO parcels VALUES (1, 'sorted')", undefined, all)
  for (const i of ids.keys())
    expect(readFile(directory, i, 'SELECT id, status FROM parcels')).toEqual([{ id: 1, status: 'sorted' }])
}

function registerEarlierRelease(coordinator: EtcdClusterCoordinator, featureLevel = 5) {
  return coordinator.registerNodeSession({
    clusterId,
    nodeId: earlierRelease,
    ttlMs: 60_000,
    dataBearing: true,
    voting: true,
    featureLevel,
  })
}

function beforeGroupCreation(groupKey: string, step: () => Promise<unknown>): Interceptor {
  let pending = true
  return (options, nextCall) => {
    const call = nextCall(options)
    if (!options.method_definition.path.endsWith('/Txn')) return new InterceptingCall(call)
    return new InterceptingCall(call, {
      sendMessage: (request: ITxnRequest, forward) => {
        const writes = request.success?.flatMap(op => op.request_txn?.success ?? [op]) ?? []
        if (!pending || !writes.some(op => op.request_put?.key?.toString() === groupKey)) return forward(request)
        pending = false
        step().then(
          () => forward(request),
          (error: Error) => {
            pending = true
            call.cancelWithStatus(status.ABORTED, error.message)
          },
        )
      },
    })
  }
}

describe.skipIf(!builtSirannonSqliteBindingPath())('creating a replication group without a feature level', () => {
  it('replicates pages and keeps confirmed writes through a failover', () =>
    onEtcd(async (directory, hosts) => {
      const keyPrefix = randomUUID()
      const oracle = new EtcdOracle(hosts, keyPrefix, clusterId, groupId)
      const cluster = pageCluster(hosts, keyPrefix, groupId, directory)
      const { engines, nodesWithoutDriverSetting, openNode, stop, until } = cluster
      for (const i of ids.keys()) nodesWithoutDriverSetting.add(i)
      try {
        for (const i of ids.keys()) await openNode(i)
        expect(await oracle.groupRecord(groupId)).toMatchObject({ featureLevel: 7 })
        await replicatesToEveryFile(cluster, directory)
        const failed = engines.findIndex(engine => engine.status().health.canWrite)
        await stop(failed)
        const survivors = engines.filter((_, i) => i !== failed)
        await until(() => writer(survivors) !== undefined)
        expect(await writer(survivors)?.query('SELECT id, status FROM parcels')).toEqual([{ id: 1, status: 'sorted' }])
        expect(warnings).toEqual([])
      } finally {
        await closeCluster(cluster)
      }
    }))

  it('replicates rows with a warning when no driver has Sirannon SQLite', () =>
    onEtcd(async (directory, hosts) => {
      const keyPrefix = randomUUID()
      const oracle = new EtcdOracle(hosts, keyPrefix, clusterId, groupId)
      const cluster = pageCluster(hosts, keyPrefix, groupId, directory)
      const { drivers, nodesWithoutDriverSetting, openNode } = cluster
      for (const i of ids.keys()) {
        drivers[i] = betterSqlite3()
        nodesWithoutDriverSetting.add(i)
      }
      try {
        for (const i of ids.keys()) await openNode(i)
        expect(await oracle.groupRecord(groupId)).toMatchObject({ featureLevel: 5 })
        await replicatesToEveryFile(cluster, directory)
        expect(warnings.map(warning => warning.message)).toEqual([expect.stringContaining(`'${ids[0]}' (level 5)`)])
        expect(warnings[0]?.message).toContain('@delali/sirannon-sqlite')
      } finally {
        await closeCluster(cluster)
      }
    }))

  it('replicates rows with a warning when a node of an earlier release joins during the creation', () =>
    onEtcd(async (directory, hosts) => {
      const keyPrefix = randomUUID()
      const oracle = new EtcdOracle(hosts, keyPrefix, clusterId, groupId)
      const cluster = pageCluster(hosts, keyPrefix, groupId, directory)
      const { coordinators, engines, interceptCoordinator, openNode, until } = cluster
      const groupKey = `${keyPrefix}/clusters/${clusterId}/groups/${groupId}`
      interceptCoordinator(
        0,
        beforeGroupCreation(groupKey, () => registerEarlierRelease(coordinators[0])),
      )
      try {
        for (const i of ids.keys()) await openNode(i)
        expect(await oracle.groupRecord(groupId)).toMatchObject({ featureLevel: 5 })
        expect(warnings.map(warning => warning.message)).toEqual([
          expect.stringContaining(`'${earlierRelease}' (level 5)`),
        ])
        await replicatesToEveryFile(cluster, directory)
        for (const i of ids.keys()) expect(readFile(directory, i, pageHistory)).toEqual([{ tables: 0 }])

        await coordinators[0].deregisterNodeSession(clusterId, earlierRelease)
        await coordinators[0].raiseFeatureLevel({ clusterId, groupId, featureLevel: 6 })
        await until(
          async () => (await oracle.groupRecord(groupId))?.featureLevel === 6 && writer(engines) !== undefined,
        )
        await writer(engines)?.execute("INSERT INTO parcels VALUES (2, 'loaded')", undefined, all)
        for (const i of ids.keys())
          expect(readFile(directory, i, 'SELECT count(*) AS parcels FROM parcels')).toEqual([{ parcels: 2 }])
      } finally {
        await closeCluster(cluster)
      }
    }))

  it('keeps the layout that a node of an earlier release reads when that node joins during the creation', () =>
    onEtcd(async (directory, hosts) => {
      const keyPrefix = randomUUID()
      const oracle = new EtcdOracle(hosts, keyPrefix, clusterId, groupId)
      const cluster = pageCluster(hosts, keyPrefix, groupId, directory)
      const { coordinators, engines, interceptCoordinator, openNode, until } = cluster
      const groupKey = `${keyPrefix}/clusters/${clusterId}/groups/${groupId}`
      const layout = "SELECT type, name FROM sqlite_schema WHERE name LIKE '%column_versions' AND type != 'index'"
      interceptCoordinator(
        0,
        beforeGroupCreation(groupKey, () => registerEarlierRelease(coordinators[0], 6)),
      )
      try {
        for (const i of ids.keys()) await openNode(i)
        expect(await oracle.groupRecord(groupId)).toMatchObject({ featureLevel: 6 })
        expect(warnings).toEqual([])
        await replicatesToEveryFile(cluster, directory)
        for (const i of ids.keys())
          expect(readFile(directory, i, layout)).toEqual([{ type: 'table', name: '_sirannon_column_versions' }])
        const raise = () => coordinators[0].raiseFeatureLevel({ clusterId, groupId, featureLevel: 7 })
        await expect(raise()).rejects.toThrow(`Node '${earlierRelease}' supports feature level 6`)
        expect(await oracle.groupRecord(groupId)).toMatchObject({ featureLevel: 6 })
        await coordinators[0].deregisterNodeSession(clusterId, earlierRelease)
        await raise()
        const converted = JSON.stringify([{ type: 'view', name: '_sirannon_column_versions' }])
        await until(() => [...ids.keys()].every(i => JSON.stringify(readFile(directory, i, layout)) === converted))
        await writer(engines)?.execute("INSERT INTO parcels VALUES (2, 'loaded')", undefined, all)
        for (const i of ids.keys())
          expect(readFile(directory, i, 'SELECT count(*) AS parcels FROM parcels')).toEqual([{ parcels: 2 }])
      } finally {
        await closeCluster(cluster)
      }
    }))

  it('replicates pages from a primary whose file has another page size', () =>
    onEtcd(async (directory, hosts) => {
      const seed = new DatabaseSync(join(directory, `${ids[0]}.db`))
      seed.exec('PRAGMA page_size = 8192; CREATE TABLE depots (id INTEGER PRIMARY KEY); INSERT INTO depots VALUES (7)')
      seed.close()
      const cluster = pageCluster(hosts, randomUUID(), groupId, directory)
      try {
        for (const i of ids.keys()) await cluster.openNode(i)
        await replicatesToEveryFile(cluster, directory)
        for (const i of ids.keys()) {
          expect(readFile(directory, i, 'SELECT id FROM depots')).toEqual([{ id: 7 }])
          expect(readFile(directory, i, 'PRAGMA page_size')).toEqual([{ page_size: 8192 }])
          expect(readFile(directory, i, pageHistory)).toEqual([{ tables: 1 }])
        }
      } finally {
        await closeCluster(cluster)
      }
    }))

  it('replicates rows while a voter without a driver setting has attached no database', () =>
    onEtcd(async (directory, hosts) => {
      const keyPrefix = randomUUID()
      const oracle = new EtcdOracle(hosts, keyPrefix, clusterId, groupId)
      const cluster = pageCluster(hosts, keyPrefix, groupId, directory)
      const { coordinators, drivers, nodesWithoutDriverSetting, openNode, startNode, stop } = cluster
      drivers[2] = betterSqlite3()
      nodesWithoutDriverSetting.add(2)
      try {
        await startNode(2)
        await openNode(0)
        await openNode(1)
        expect(await oracle.groupRecord(groupId)).toMatchObject({ featureLevel: 5 })
        expect(warnings.map(warning => warning.message)).toEqual([expect.stringContaining(`: '${ids[2]}'`)])
        const raise = () => coordinators[0].raiseFeatureLevel({ clusterId, groupId, featureLevel: 6 })
        await expect(raise()).rejects.toThrow(`Node '${ids[2]}' supports feature level 5`)
        await stop(2)
        await openNode(2)
        await replicatesToEveryFile(cluster, directory)
        await expect(raise()).rejects.toThrow(`Node '${ids[2]}' supports feature level 5`)
      } finally {
        await closeCluster(cluster)
      }
    }))

  it('attaches databases of both drivers to a node without a driver setting', () =>
    onEtcd(async (directory, hosts) => {
      const cluster = pageCluster(hosts, randomUUID(), groupId, directory)
      const { nodesWithoutDriverSetting, startNode, until } = cluster
      nodesWithoutDriverSetting.add(0)
      const { node, registry, nodeId } = await startNode(0)
      const stock = new Sirannon({ driver: betterSqlite3(), writerPoolSize: 1 })
      async function createParcels(owner: Sirannon, id: string, featureLevel?: 5) {
        const db = await owner.open(id, join(directory, `${id}.db`), { replicated: true })
        const engine = await node.attach(db, {
          groupId: id,
          role: 'primary',
          votingDataBearingNodeIds: [nodeId],
          featureLevel,
        })
        await until(() => engine.status().health.canWrite)
        await engine.execute('CREATE TABLE parcels (id INTEGER PRIMARY KEY)')
      }
      try {
        await createParcels(registry, 'orders', 5)
        await createParcels(stock, 'invoices', 5)
        await createParcels(registry, 'returns')
        expect(warnings.map(warning => warning.message)).toEqual([expect.stringContaining(`'${nodeId}' (level 5)`)])
      } finally {
        await closeCluster(cluster)
        await stock.shutdown()
      }
    }))

  it('starts row replication on the file of a primary whose page replication the coordinator refused', () =>
    onEtcd(async (directory, hosts) => {
      const keyPrefix = randomUUID()
      const oracle = new EtcdOracle(hosts, keyPrefix, clusterId, groupId)
      const cluster = pageCluster(hosts, keyPrefix, groupId, directory)
      const { coordinators, interceptCoordinator, openNode, stop } = cluster
      const groupKey = `${keyPrefix}/clusters/${clusterId}/groups/${groupId}`
      interceptCoordinator(
        0,
        beforeGroupCreation(groupKey, () => registerEarlierRelease(coordinators[0])),
      )
      try {
        await expect(openNode(0, 6)).rejects.toThrow(`Node '${earlierRelease}' supports feature level 5`)
        await stop(0)
        for (const i of ids.keys()) await openNode(i, 5)
        expect(await oracle.groupRecord(groupId)).toMatchObject({ featureLevel: 5 })
        await replicatesToEveryFile(cluster, directory)
      } finally {
        await closeCluster(cluster)
      }
    }))

  it('starts row replication on the file of a primary that lost the coordinator while it created page replication', () =>
    onEtcd(async (directory, hosts) => {
      const keyPrefix = randomUUID()
      const oracle = new EtcdOracle(hosts, keyPrefix, clusterId, groupId)
      const cluster = pageCluster(hosts, keyPrefix, groupId, directory)
      const { interceptCoordinator, openNode, stop } = cluster
      const groupKey = `${keyPrefix}/clusters/${clusterId}/groups/${groupId}`
      let reachable = false
      interceptCoordinator(
        0,
        beforeGroupCreation(groupKey, async () => {
          if (!reachable) throw new Error('The coordinator went away')
        }),
      )
      try {
        await expect(openNode(0)).rejects.toThrow('The coordinator went away')
        await stop(0)
        reachable = true
        expect(await oracle.groupRecord(groupId)).toBeNull()
        expect(readFile(directory, 0, pageHistory)).toEqual([{ tables: 1 }])
        for (const i of ids.keys()) await openNode(i, 5)
        expect(await oracle.groupRecord(groupId)).toMatchObject({ featureLevel: 5 })
        await replicatesToEveryFile(cluster, directory)
      } finally {
        await closeCluster(cluster)
      }
    }))

  it('keeps the page history of a file that an operator attaches under the wrong group ID', () =>
    onEtcd(async (directory, hosts) => {
      const cluster = pageCluster(hosts, randomUUID(), groupId, directory)
      const { engines, openNode, startNode, stop, until } = cluster
      const path = join(directory, `${ids[0]}.db`)
      try {
        await openNode(0)
        await openNode(1)
        await until(() => writer(engines) !== undefined)
        await writer(engines)?.execute('CREATE TABLE parcels (id INTEGER PRIMARY KEY)', undefined, {
          writeConcern: { level: 'majority', timeoutMs: 15_000 },
        })
        await stop(1)
        await stop(0)
        const { node, registry, nodeId } = await startNode(0)
        for (const featureLevel of [undefined, 5] as const) {
          const db = await registry.open('mistyped', path, { replicated: true })
          const attaching = node.attach(db, {
            groupId: 'mistyped',
            role: 'primary',
            votingDataBearingNodeIds: [nodeId],
            featureLevel,
          })
          await expect(attaching).rejects.toMatchObject({ code: 'REPLICATION_ERROR' })
          await registry.close('mistyped')
        }
        await stop(0)
        for (const i of ids.keys()) await openNode(i)
        await until(() => engines.every(engine => engine.status().coordinator?.inSyncNodeIds.length === ids.length))
        await writer(engines)?.execute('INSERT INTO parcels VALUES (1)', undefined, all)
        for (const i of ids.keys()) expect(readFile(directory, i, 'SELECT id FROM parcels')).toEqual([{ id: 1 }])
      } finally {
        await closeCluster(cluster)
      }
    }))

  it('refuses a database without Sirannon SQLite on a node of a group with page replication', () =>
    onEtcd(async (directory, hosts) => {
      const cluster = pageCluster(hosts, randomUUID(), groupId, directory)
      const { engines, nodesWithoutDriverSetting, openNode, startNode, stop } = cluster
      const stock = new Sirannon({ driver: betterSqlite3(), writerPoolSize: 1 })
      nodesWithoutDriverSetting.add(2)
      try {
        for (const i of ids.keys()) await openNode(i)
        await replicatesToEveryFile(cluster, directory)
        await stop(2)
        const { node, registry, nodeId } = await startNode(2)
        const attachInvoices = async (id: string) =>
          node.attach(await stock.open(id, join(directory, `${id}.db`), { replicated: true }), {
            groupId: id,
            role: 'primary',
            votingDataBearingNodeIds: [nodeId],
          })
        const parcels = await registry.open(groupId, join(directory, `${nodeId}.db`), { replicated: true })
        const [attached, refused] = await Promise.allSettled([
          node.attach(parcels, { groupId, role: 'replica', votingDataBearingNodeIds: ids, maxChangeBytes: 4096 }),
          attachInvoices('invoices'),
        ])
        expect(refused).toMatchObject({ status: 'rejected', reason: { code: 'REPLICATION_ERROR' } })
        if (attached.status === 'rejected') throw attached.reason
        engines[2] = attached.value
        await cluster.until(() =>
          engines.every(engine => engine.status().coordinator?.inSyncNodeIds.length === ids.length),
        )
        await writer(engines)?.execute("INSERT INTO parcels VALUES (2, 'loaded')", undefined, all)
        expect(readFile(directory, 2, 'SELECT count(*) AS parcels FROM parcels')).toEqual([{ parcels: 2 }])
      } finally {
        await closeCluster(cluster)
        await stock.shutdown()
      }
    }))

  it('keeps replicating rows on a restarted node without Sirannon SQLite while another group lists it for pages', () =>
    onEtcd(async (directory, hosts) => {
      const keyPrefix = randomUUID()
      const oracle = new EtcdOracle(hosts, keyPrefix, clusterId, groupId)
      const cluster = pageCluster(hosts, keyPrefix, groupId, directory)
      const { drivers, nodes, nodesWithoutDriverSetting, registries, startNode, stop, until } = cluster
      drivers[2] = betterSqlite3()
      nodesWithoutDriverSetting.add(2)
      const path = (i: number, id: string) => join(directory, `${id}-${ids[i]}.db`)
      const attach = async (i: number, id: string) =>
        nodes[i].attach(await registries[i].open(id, path(i, id), { replicated: true }), {
          groupId: id,
          role: i === 0 ? 'primary' : 'replica',
          votingDataBearingNodeIds: ids,
          maxChangeBytes: 4096,
        })
      try {
        for (const i of ids.keys()) await startNode(i)
        const returns = await Promise.all([0, 1, 2].map(i => attach(i, 'returns')))
        const everyCopyInSync = () => {
          const primary = writer(returns)
          return (
            primary?.nodeId === preferredVoter('returns') &&
            primary.status().coordinator?.inSyncNodeIds.length === ids.length
          )
        }
        await until(everyCopyInSync)
        await writer(returns)?.execute('CREATE TABLE returns (id INTEGER PRIMARY KEY)', undefined, all)
        await stop(2)
        await Promise.all([0, 1].map(i => attach(i, groupId)))
        expect(await oracle.groupRecord('returns')).toMatchObject({ featureLevel: 5 })
        expect(await oracle.groupRecord(groupId)).toMatchObject({ featureLevel: 7 })

        await startNode(2)
        returns[2] = await attach(2, 'returns')
        await expect(attach(2, groupId)).rejects.toMatchObject({ code: 'PROTOCOL_VERSION_MISMATCH' })
        await until(everyCopyInSync)
        await writer(returns)?.execute('INSERT INTO returns VALUES (1)', undefined, all)
        for (const i of ids.keys())
          expect(readRowsInSeparateProcess(path(i, 'returns'), 'SELECT id FROM returns')).toEqual([{ id: 1 }])
      } finally {
        await closeCluster(cluster)
      }
    }))

  it('creates one group when two primaries start at the same time', () =>
    onEtcd(async (directory, hosts) => {
      const cluster = pageCluster(hosts, randomUUID(), groupId, directory)
      const { engines, openNode, startNode } = cluster
      try {
        const started = await Promise.all([startNode(0), startNode(1)])
        await Promise.all(
          started.map(async ({ node, registry, nodeId }, i) => {
            const db = await registry.open(groupId, join(directory, `${nodeId}.db`), { replicated: true })
            engines[i] = await node.attach(db, {
              groupId,
              role: 'primary',
              votingDataBearingNodeIds: ids,
              maxChangeBytes: 4096,
            })
          }),
        )
        await openNode(2)
        await replicatesToEveryFile(cluster, directory)
      } finally {
        await closeCluster(cluster)
      }
    }))

  it('refuses a later voter that lacks Sirannon SQLite and states what it needs', () =>
    onEtcd(async (directory, hosts) => {
      const cluster = pageCluster(hosts, randomUUID(), groupId, directory)
      const { drivers, engines, openNode, until } = cluster
      drivers[2] = betterSqlite3()
      try {
        await openNode(0)
        await openNode(1)
        await expect(openNode(2)).rejects.toMatchObject({
          code: 'PROTOCOL_VERSION_MISMATCH',
          message: expect.stringContaining('@delali/sirannon-sqlite'),
        })
        await until(() => writer(engines) !== undefined)
        await writer(engines)?.execute('CREATE TABLE parcels (id INTEGER PRIMARY KEY)', undefined, {
          writeConcern: { level: 'majority', timeoutMs: 15_000 },
        })
        for (const i of [0, 1]) expect(readFile(directory, i, 'SELECT * FROM parcels')).toEqual([])
      } finally {
        await closeCluster(cluster)
      }
    }))
})
