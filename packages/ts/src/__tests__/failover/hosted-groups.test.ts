import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { setTimeout as delay } from 'node:timers/promises'
import { InterceptingCall, type Interceptor } from '@grpc/grpc-js'
import type { ITxnRequest } from 'etcd3'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { SirannonClient } from '../../client/index.js'
import { ChangeTracker } from '../../core/cdc/change-tracker.js'
import { Sirannon } from '../../core/sirannon.js'
import { nodeSqlite } from '../../drivers/node/index.js'
import { createEtcdCoordinator } from '../../replication/coordinator/etcd.js'
import { ReplicationEngine } from '../../replication/engine.js'
import { executeOnce, WRITE_RECEIPTS_SCHEMA } from '../../replication/execute-once.js'
import { ReplicationNode } from '../../replication/node.js'
import { ReplicationPool } from '../../replication/replication-pool.js'
import { PrimaryReplicaTopology } from '../../replication/topology/primary-replica.js'
import { ReplicationChange } from '../../transport/grpc/generated/replication.js'
import { GrpcReplicationTransport } from '../../transport/grpc/index.js'
import { listenOnLoopback } from '../e2e/lib/listening-server.js'
import {
  allocatePorts,
  cleanupRunResources,
  failoverRunPrefix,
  startEtcdCluster,
  waitForEtcdHealthy,
} from './docker.js'
import { EtcdOracle } from './etcd-oracle.js'
import { SessionRegistrationOrder } from './session-registration-order.js'

const ids = ['storage-east', 'storage-north', 'storage-west']
const tenants = ['orders', 'catalogue', 'inventory', 'shipments', 'accounts', 'schedules']
const namespace = 'hosted-groups-' + randomUUID()
const registrationOrder = new SessionRegistrationOrder(namespace + '/clusters/warehouse/nodes/' + ids[2])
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
const history = [
  ...migrations,
  ...Array.from({ length: 9 }, (_, i) => ({
    version: i + 2,
    name: 'audit_' + String(i) + '_' + 'x'.repeat(1200),
    up: 'UPDATE stock SET quantity = quantity WHERE id = 1',
  })),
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
  const coordinator = createEtcdCoordinator({
    hosts: endpoints,
    keyPrefix: namespace,
    allowInsecure: true,
    grpcOptions: index === 2 ? { interceptors: [registrationOrder.intercept] } : undefined,
  })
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
    maxPendingWrites: 2,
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
      maxChangeBytes: id === 'accounts' || id === 'inventory' ? 4096 : undefined,
      writeForwarding: true,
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
    await open(0)
    const inventory = registries[0].get('inventory')
    if (!inventory) throw new Error('Missing inventory database')
    await inventory.migrate(history)
    for (let i = 1; i < ids.length; i++) await open(i)
    await until(() => tenants.every(synced), 'Every copy must join its in-sync set')
  })
  afterAll(async () => {
    await Promise.allSettled(nodes.map((_, index) => stop(index)))
    if (dockerStarted) await cleanupRunResources(dockerPrefix)
    if (directory) await rm(directory, { force: true, recursive: true })
  })
  it('reopens every voter for a retry without applying the same invoice twice', async () => {
    const id = 'invoices-1'
    const copies = ids.map(() => new Sirannon({ driver: nodeSqlite(), writerPoolSize: 1 }))
    const pools = nodes.map(
      (node, index) =>
        new ReplicationPool({
          node,
          registry: copies[index],
          maxOpen: 1,
          idleTimeoutMs: 200,
          resolve: async group =>
            group === id || group === 'packages'
              ? {
                  path: join(directory, ids[index] + '-' + group + '.sqlite'),
                  replication: { role: index === 0 ? 'primary' : 'replica', votingDataBearingNodeIds: ids },
                }
              : undefined,
        }),
    )
    const request = {
      scope: 'billing',
      requestId: 'invoice-27',
      sql: 'UPDATE invoices SET total = total + 12 WHERE id = 27',
    }
    const all = { writeConcern: { level: 'all', timeoutMs: 5000 } } as const
    try {
      await Promise.all(pools.map(pool => pool.start()))
      await pools[0].withDatabase(id, async engine => {
        await until(() => synced(id) && primary(id) === 0, 'Every voter must join')
        await engine.execute(WRITE_RECEIPTS_SCHEMA, undefined, all)
        await engine.execute('CREATE TABLE invoices(id INTEGER PRIMARY KEY, total INTEGER)', undefined, all)
        await engine.execute('INSERT INTO invoices VALUES(27, 43)', undefined, all)
        await executeOnce(engine, request, all)
        await expect(pools[0].withDatabase('packages', async () => {})).rejects.toMatchObject({
          code: 'WRITE_OVERLOADED',
        })
      })
      await until(() => pools.every(pool => pool.size === 0), 'Every voter must close its idle copy')
      await pools[0].withDatabase(id, async engine => {
        await until(() => synced(id) && primary(id) === 0, 'Every voter must rejoin')
        await executeOnce(engine, request, all)
      })
      await until(() => pools.every(pool => pool.size === 0), 'Every voter must release its file after the retry')
      const server = await listenOnLoopback(copies[0], {
        databasePool: pools[0],
        acceptSql: true,
        resolveExecutionTarget: databaseId => copies[0].resolve(databaseId),
      })
      const url = `http://127.0.0.1:${server.listeningPort}`
      const http = new SirannonClient(url, { transport: 'http' })
      const socket = new SirannonClient(url, { transport: 'websocket', autoReconnect: false })
      try {
        await http.database(id).execute('UPDATE invoices SET total = total + 1 WHERE id = 27')
        await until(() => pools.every(pool => pool.size === 0), 'The HTTP request must release its database')
        const sql = 'SELECT total FROM invoices WHERE id = 27'
        expect(await socket.database(id).query(sql)).toEqual([{ total: 56 }])
        await delay(600)
        await expect(http.database('packages').query('SELECT 1')).rejects.toMatchObject({ code: 'WRITE_OVERLOADED' })
        expect(await socket.database(id).query(sql)).toEqual([{ total: 56 }])
      } finally {
        socket.close()
        http.close()
        await server.close()
      }
      await until(() => pools.every(pool => pool.size === 0), 'The closed socket must release its database')
      await nodes[0].setDraining(true)
      try {
        await until(() => pools[1].groupState(id)?.currentPrimary?.nodeId === ids[1], 'A closed replica must take over')
        await Promise.all(coordinators.map((coordinator, i) => coordinator.deregisterNodeSession('warehouse', ids[i])))
        await until(
          () => pools.every(pool => pool.groupState(id)?.inSyncNodeIds.length === 0),
          'All three voters must replace their sessions before the next request',
        )
        await pools[1].withDatabase(id, async (engine, database) => {
          await until(
            () => primary(id) === 1 && engine.status().coordinator?.inSyncNodeIds.includes(ids[2]) === true,
            'The new primary must recover and admit the voter that is not draining',
          )
          expect(nodes.map(node => node.database(id)?.status().health.canWrite)).toEqual([false, true, false])
          await executeOnce(engine, request, write)
          await database.execute('UPDATE invoices SET total = total + 1 WHERE id = 27', undefined, write)
        })
      } finally {
        await nodes[0].setDraining(false)
      }
      await until(() => pools.every(pool => pool.size === 0), 'Every copy must close after promotion')
      for (const index of ids.keys()) expect(rows(index, id, 'SELECT * FROM invoices')).toEqual([{ id: 27, total: 57 }])
    } finally {
      await Promise.allSettled(pools.map(pool => pool.stop()))
      await Promise.allSettled(copies.map(registry => registry.shutdown()))
    }
  })
  it('recovers a slow replica on a shared connection without another write or a node restart', async () => {
    const id = 'deliveries-slow'
    const copies = ids.map(() => new Sirannon({ driver: nodeSqlite({ busyTimeout: 10000 }), writerPoolSize: 1 }))
    try {
      for (const [index, registry] of copies.entries()) {
        const db = await registry.open(id, join(directory, ids[index] + '-' + id + '.sqlite'), { replicated: true })
        await nodes[index].attach(db, {
          groupId: id,
          role: index === 0 ? 'primary' : 'replica',
          votingDataBearingNodeIds: ids,
          batchSize: 1,
          batchIntervalMs: 20,
          maxPendingBatches: 1,
          ackTimeoutMs: 150,
          maxReplicaLagMs: 600,
        })
      }
      await until(() => synced(id) && primary(id) >= 0, 'All three copies must start in sync')
      const leader = primary(id)
      const db = copies[leader].get(id)
      const slow = copies[(leader + 1) % ids.length].get(id)
      if (!db || !slow) throw new Error('Missing delivery database')
      const engine = nodes[leader].database(id)
      if (!engine) throw new Error('Missing delivery group')
      await db.execute('CREATE TABLE parcels(id INTEGER PRIMARY KEY, weight INTEGER)', undefined, write)
      await db.execute(WRITE_RECEIPTS_SCHEMA, undefined, write)
      const request = {
        scope: 'é'.repeat(512),
        requestId: 'w'.repeat(1024),
        sql: 'INSERT INTO parcels(weight) VALUES (?)',
        params: [35],
      }
      const invalid = { code: 'INVALID_REQUEST' }
      await expect(executeOnce(engine, { ...request, scope: request.scope + 'x' })).rejects.toMatchObject(invalid)
      await expect(executeOnce(engine, { ...request, requestId: request.requestId + 'x' })).rejects.toMatchObject(
        invalid,
      )
      await expect(executeOnce(engine, request, { writeConcern: { level: 'local' } })).rejects.toMatchObject(invalid)
      await engine.transaction(async () => {
        await expect(executeOnce(engine, request)).rejects.toMatchObject(invalid)
      })
      const other = tenants.find(group => primary(group) === leader)
      const busy = other && nodes[leader].database(other)
      const replica = nodes[(leader + 1) % ids.length].database(id)
      if (!busy || !replica) throw new Error('Expected two groups on one primary')
      let release = () => {}
      const hold = new Promise<void>(resolve => {
        release = resolve
      })
      const slots = [busy.transaction(() => hold), busy.transaction(() => hold)]
      try {
        const overloaded = { code: 'WRITE_OVERLOADED' }
        await expect(engine.execute(request.sql, [73])).rejects.toMatchObject(overloaded)
        await expect(replica.forwardStatements([{ sql: request.sql, params: [74] }])).rejects.toMatchObject(overloaded)
        expect(rows(leader, id, 'SELECT id FROM parcels')).toEqual([])
      } finally {
        release()
        await Promise.all(slots)
      }
      const lock = new DatabaseSync(slow.path)
      try {
        lock.exec('BEGIN IMMEDIATE')
        for (let call = 0; call < 2; call++) {
          await expect(
            executeOnce(engine, request, { writeConcern: { level: 'all', timeoutMs: 100 } }),
          ).rejects.toMatchObject({ code: 'WRITE_CONCERN_ERROR' })
          expect(rows(leader, id, 'SELECT weight FROM parcels')).toEqual([{ weight: 35 }])
        }
        await db.execute('INSERT INTO parcels(weight) VALUES (19)', undefined, write)
        expect(synced(id)).toBe(false)
        expect(lock.prepare('SELECT id FROM parcels').all()).toEqual([])
      } finally {
        lock.close()
      }
      await until(() => synced(id), 'Every copy must rejoin after the writer becomes available')
      for (const index of copies.keys())
        expect(rows(index, id, 'SELECT weight FROM parcels ORDER BY id')).toEqual([{ weight: 35 }, { weight: 19 }])
      await nodes[leader].detach(id)
      const restarted = await nodes[leader].attach(db, { groupId: id, role: 'primary', votingDataBearingNodeIds: ids })
      await until(() => synced(id) && primary(id) === leader, 'The returning primary must prove its history')
      await expect(executeOnce(restarted, { ...request, params: [36] })).rejects.toMatchObject({
        code: 'INVALID_REQUEST',
      })
      const all = { writeConcern: { level: 'all', timeoutMs: 10000 } } as const
      const retries = await Promise.all([executeOnce(restarted, request, all), executeOnce(restarted, request, all)])
      expect(retries).toEqual(Array(2).fill({ changes: 1, lastInsertRowId: 1 }))
      for (const index of copies.keys())
        expect(rows(index, id, 'SELECT id, weight FROM parcels ORDER BY id')).toEqual([
          { id: 1, weight: 35 },
          { id: 2, weight: 19 },
        ])
    } finally {
      await Promise.all(nodes.map(node => node.detach(id)))
      await Promise.all(copies.map(copy => copy.shutdown()))
    }
  })
  it('catches up every copy when the lease watch arrives before the registration reply', async () => {
    const returning = 2
    const group = tenants.find(id => primary(id, returning) >= 0)
    if (!group) throw new Error('Expected a group with another primary')
    const db = registries[primary(group)].get(group)
    if (!db) throw new Error('Missing database')
    await db.execute('CREATE TABLE deliveries(id INTEGER PRIMARY KEY, quantity INTEGER NOT NULL)', undefined, write)
    await db.execute('INSERT INTO deliveries VALUES (1, 21)', undefined, write)
    const oracle = new EtcdOracle(endpoints, namespace, 'warehouse', group)
    const previous = await oracle.nodeSession(ids[returning])
    if (!previous) throw new Error('Missing node session')
    registrationOrder.hold(previous.leaseId)
    try {
      await coordinators[returning].deregisterNodeSession('warehouse', ids[returning])
      await until(() => registrationOrder.watchPrecedesReply, 'The returning node must observe the replacement session')
      await db.execute('INSERT INTO deliveries VALUES (2, 34)', undefined, write)
    } finally {
      registrationOrder.release()
    }
    await until(
      () =>
        tenants.every(id => synced(id) && nodes.every(node => node.database(id)?.status().health.state === 'healthy')),
      'Every group must recover its three copies after the registration reply',
      90000,
    )
    const replacement = await oracle.nodeSession(ids[returning])
    expect(replacement).not.toBeNull()
    expect(replacement?.leaseId).not.toBe(previous.leaseId)
    for (const index of nodes.keys())
      expect(rows(index, group, 'SELECT id, quantity FROM deliveries ORDER BY id')).toEqual([
        { id: 1, quantity: 21 },
        { id: 2, quantity: 34 },
      ])
  })
  it('admits both replicas at the last assigned position after the primary reopens an empty change log', async () => {
    const group = 'archived-stock'
    const close = new Map<number, () => Promise<void>>()
    async function openCopy(index: number) {
      const coordinator = createEtcdCoordinator({ hosts: endpoints, keyPrefix: namespace, allowInsecure: true })
      const registry = new Sirannon({ driver: nodeSqlite() })
      const node = new ReplicationNode({
        nodeId: ids[index],
        clusterId: 'archive',
        coordinator,
        transport: { host: '127.0.0.1', insecure: true },
        controller: { enabled: false },
      })
      close.set(index, async () => {
        await node.stop()
        await registry.shutdown()
        await coordinator.close()
      })
      const db = await registry.open(group, join(directory, ids[index] + '-' + group + '.sqlite'), {
        replicated: true,
        cdcRetention: 150,
        cdcPollInterval: 5,
      })
      const engine = await node.attach(db, {
        groupId: group,
        role: index === 0 ? 'primary' : 'replica',
        votingDataBearingNodeIds: ids,
      })
      return { db, engine }
    }

    try {
      const source = await openCopy(0)
      const local = { writeConcern: { level: 'local' } } as const
      await source.db.execute(
        'CREATE TABLE parcels(id INTEGER PRIMARY KEY, quantity INTEGER NOT NULL)',
        undefined,
        local,
      )
      await source.db.watch('parcels')
      const feed = source.db.on('parcels').subscribe(() => {})
      const expected = [
        { id: 14, quantity: 8 },
        { id: 27, quantity: 13 },
      ]
      try {
        await source.db.executeBatch(
          'INSERT INTO parcels VALUES (?, ?)',
          expected.map(row => [row.id, row.quantity]),
          local,
        )
        await until(
          () => rows(0, group, 'SELECT count(*) AS n FROM _sirannon_changes')[0].n === 0,
          'Retention must empty the change log',
        )
      } finally {
        feed.unsubscribe()
      }
      expect(rows(0, group, "SELECT seq FROM sqlite_sequence WHERE name = '_sirannon_changes'")).toEqual([{ seq: 3 }])
      await close.get(0)?.()
      close.delete(0)
      const reopened = await openCopy(0)
      const replicas = await Promise.all([openCopy(1), openCopy(2)])
      await until(
        () =>
          reopened.engine.status().coordinator?.inSyncNodeIds.length === 3 &&
          replicas.every(copy => copy.engine.status().health.state === 'healthy'),
        'Both copies must join the reopened primary',
      )
      expect(reopened.engine.getCurrentSeq()).toBe(3n)
      for (const copy of replicas) expect(copy.engine.getAppliedSeq(ids[0])).toBe(3n)
      for (const index of close.keys())
        expect(rows(index, group, 'SELECT id, quantity FROM parcels ORDER BY id')).toEqual(expected)
    } finally {
      await Promise.all([...close.values()].map(stopCopy => stopCopy()))
    }
  })
  it('recovers the other primaries while one group holds its writer across a session change', async () => {
    const clusterId = 'receivables'
    const nodeId = 'billing-storage'
    const registry = new Sirannon({ driver: nodeSqlite() })
    const coordinator = createEtcdCoordinator({ hosts: endpoints, keyPrefix: namespace, allowInsecure: true })
    const node = new ReplicationNode({
      nodeId,
      clusterId,
      coordinator,
      transport: { host: '127.0.0.1', insecure: true },
      sessionTtlMs: 2000,
      controller: { enabled: false, tickIntervalMs: 100 },
    })
    let release = () => {}
    const gate = new Promise<void>(resolve => {
      release = resolve
    })
    try {
      const openGroup = async (groupId: string) => {
        const db = await registry.open(groupId, join(directory, groupId + '.sqlite'), { replicated: true })
        const engine = await node.attach(db, { groupId, role: 'primary', votingDataBearingNodeIds: [nodeId] })
        await db.execute('CREATE TABLE receipts(id INTEGER PRIMARY KEY)', undefined, write)
        return { db, engine }
      }
      const billing = await openGroup('billing')
      const statements = await openGroup('statements')
      let entered = () => {}
      const started = new Promise<void>(resolve => {
        entered = resolve
      })
      const held = billing.db
        .transaction(async tx => {
          await tx.execute('INSERT INTO receipts VALUES (1)')
          entered()
          await gate
        })
        .then(
          () => 'committed',
          (error: Error & { code?: string }) => error.code,
        )
      await started
      const statementsTerm = statements.engine.status().coordinator?.primaryTerm ?? 0n
      const billingTerm = billing.engine.status().coordinator?.primaryTerm ?? 0n
      try {
        await coordinator.deregisterNodeSession(clusterId, nodeId)
        await until(() => {
          const status = statements.engine.status()
          return (status.coordinator?.primaryTerm ?? 0n) > statementsTerm && status.health.canWrite
        }, 'The free group must accept writes in its new term')
        expect(billing.engine.status().health).toMatchObject({ state: 'failing_over', canWrite: false })
        await statements.db.execute('INSERT INTO receipts VALUES (2)', undefined, write)
      } finally {
        release()
      }
      expect(await held).toBe('STALE_PRIMARY')
      await until(() => {
        const status = billing.engine.status()
        return (status.coordinator?.primaryTerm ?? 0n) > billingTerm && status.health.canWrite
      }, 'The held group must accept writes in its new term')
      await billing.db.execute('INSERT INTO receipts VALUES (3)', undefined, write)
      for (const [group, id] of [
        ['billing', 3],
        ['statements', 2],
      ] as const) {
        const file = new DatabaseSync(join(directory, group + '.sqlite'), { readOnly: true })
        try {
          expect(file.prepare('SELECT id FROM receipts').all()).toEqual([{ id }])
        } finally {
          file.close()
        }
      }
    } finally {
      release()
      await node.stop()
      await registry.shutdown()
      await coordinator.close()
    }
  })
  it('requires a restart proof for earlier writes when an operator upgrades a group with one in-sync voter', async () => {
    const coordinator = coordinators[0]
    const group = { clusterId: 'warehouse', groupId: 'deliveries' }
    const oracle = new EtcdOracle(endpoints, namespace, group.clusterId, group.groupId)
    await coordinator.createReplicationGroupState({
      ...group,
      featureLevel: 3,
      votingDataBearingNodeIds: ids,
      currentPrimary: { nodeId: ids[0] },
      primaryTerm: 8n,
      inSyncNodeIds: [ids[0]],
    })
    const previous = await oracle.groupRecord(group.groupId)
    expect(previous).toMatchObject({ featureLevel: 3, primaryTerm: '8' })
    expect(previous).not.toHaveProperty('inSyncMajorityTerm')
    await coordinator.raiseFeatureLevel({ ...group, featureLevel: 4 })
    expect(await oracle.groupRecord(group.groupId)).toMatchObject({
      featureLevel: 4,
      inSyncMajorityTerm: '8',
      inSyncNodeIds: [ids[0]],
    })
  })
  it('rolls back a private primary write when its watch receives an unsupported group level', async () => {
    const clusterId = 'single-database'
    const groupId = 'receivables'
    const nodeId = ids[0]
    const coordinator = coordinators[0]
    const oracle = new EtcdOracle(endpoints, namespace, clusterId, groupId)
    const driver = nodeSqlite()
    const registry = new Sirannon({ driver })
    const path = join(directory, nodeId + '-' + groupId + '.sqlite')
    const db = await registry.open(groupId, path)
    const writer = await driver.open(path)
    const engine = new ReplicationEngine(db, writer, {
      nodeId,
      topology: new PrimaryReplicaTopology('primary'),
      transport: new GrpcReplicationTransport({ host: '127.0.0.1', insecure: true }),
      coordinator: { clusterId, groupId, coordinator, votingDataBearingNodeIds: [nodeId], controller: false },
    })
    const refusals: Error[] = []
    engine.on('replication-error', event => {
      if (event.operation === 'coordinator-group-state') refusals.push(event.error)
    })
    try {
      await engine.start()
      const state = await coordinator.getReplicationGroupState(clusterId, groupId)
      const record = await oracle.groupRecord(groupId)
      if (!state || !record) throw new Error('Missing replication group')
      expect(record.featureLevel).toBe(3)
      await expect(coordinator.setReplicationGroupState({ ...state, featureLevel: 4 })).rejects.toThrow(
        'supports feature level 3',
      )
      expect(await oracle.groupRecord(groupId)).toEqual(record)
      await engine.execute('CREATE TABLE invoices(id INTEGER PRIMARY KEY)')
      await db.watch('invoices')
      await engine.execute('INSERT INTO invoices VALUES (1)')
      const mismatch = {
        code: 'PROTOCOL_VERSION_MISMATCH',
        details: { supportedFeatureLevel: 3, groupFeatureLevel: 4 },
      }
      await expect(
        engine.transaction(async tx => {
          await tx.execute('INSERT INTO invoices VALUES (2)')
          await oracle.writeGroupRecord(groupId, JSON.stringify({ ...record, featureLevel: 4 }))
          await until(() => refusals.length > 0, 'The group watch must refuse the higher level')
          expect(refusals[0]).toMatchObject(mismatch)
          expect(engine.status().health.canWrite).toBe(false)
        }),
      ).rejects.toMatchObject({ code: 'STALE_PRIMARY' })
      await expect(engine.execute('INSERT INTO invoices VALUES (3)')).rejects.toMatchObject(mismatch)
      expect(rows(0, groupId, 'SELECT id FROM invoices ORDER BY id')).toEqual([{ id: 1 }])
    } finally {
      await engine.stop()
      await writer.close()
      await registry.shutdown()
    }
  })
  it('refuses an upgrade when a pending voter replaces its session during the group overwrite', async () => {
    const clusterId = 'warehouse'
    const groupId = 'settlements'
    const pending = 'settlement-storage'
    const coordinator = coordinators[0]
    const oracle = new EtcdOracle(endpoints, namespace, clusterId, groupId)
    const key = namespace + '/clusters/' + clusterId + '/groups/' + groupId
    let held = false
    let resume: (() => void) | undefined
    const intercept: Interceptor = (options, nextCall) =>
      new InterceptingCall(nextCall(options), {
        sendMessage(request: ITxnRequest, forward) {
          if (
            held ||
            !options.method_definition.path.endsWith('/Txn') ||
            !request.success?.some(op => op.request_put?.key?.toString() === key)
          )
            return forward(request)
          held = true
          resume = () => forward(request)
        },
      })
    const operator = createEtcdCoordinator({
      hosts: endpoints,
      keyPrefix: namespace,
      allowInsecure: true,
      grpcOptions: { interceptors: [intercept] },
    })
    const join = (featureLevel: number) =>
      coordinator.registerNodeSession({ clusterId, nodeId: pending, ttlMs: 10000, featureLevel })
    try {
      const { state } = await coordinator.createReplicationGroupState({
        clusterId,
        groupId,
        votingDataBearingNodeIds: ids,
        pendingVoterNodeIds: [pending],
        featureLevel: 3,
        currentPrimary: { nodeId: ids[0] },
        inSyncNodeIds: [ids[0]],
        primaryTerm: 8n,
      })
      if (!state) throw new Error('Missing replication group')
      const earlier = await oracle.groupRecord(groupId)
      await join(4)
      const overwrite = { ...state, featureLevel: 4 }
      const result = operator.setReplicationGroupState(overwrite).then(
        () => null,
        (error: unknown) => error,
      )
      await until(() => held, 'The operator must read the member sessions before it writes the group')
      await join(3)
      resume?.()
      resume = undefined
      expect(await result).toMatchObject({ message: expect.stringContaining('supports feature level 3') })
      expect(await oracle.groupRecord(groupId)).toEqual(earlier)
      await join(4)
      await operator.setReplicationGroupState(overwrite)
      expect(await oracle.groupRecord(groupId)).toMatchObject({ featureLevel: 4, inSyncMajorityTerm: '8' })
      await expect(operator.setReplicationGroupState(state)).rejects.toThrow('never lowered')
    } finally {
      resume?.()
      await operator.close()
      await coordinator.deregisterNodeSession(clusterId, pending)
    }
  })
  it('refuses a move until every destination member supports it and keeps earlier session bindings', async () => {
    const coordinator = coordinators[0]
    const source = 'archive'
    const destination = 'warehouse'
    const groupId = 'purchase-orders'
    const pending = 'inventory-storage'
    const register = (clusterId: string, nodeId: string, featureLevel: number) =>
      coordinator.registerNodeSession({ clusterId, nodeId, ttlMs: 10000, featureLevel })
    const old = await register(source, ids[0], 4)
    await register(source, pending, 4)
    const group = await coordinator.setReplicationGroupState({
      clusterId: source,
      groupId,
      featureLevel: 4,
      votingDataBearingNodeIds: [ids[0]],
      pendingVoterNodeIds: [pending],
      currentPrimary: { nodeId: ids[0] },
      primaryTerm: 8n,
      durabilityPointSeq: 13n,
      inSyncNodeIds: [ids[0]],
      inSyncSessionLeases: { [ids[0]]: old.lease.id },
    })
    try {
      await coordinator.deregisterNodeSession(source, ids[0])
      await coordinator.deregisterNodeSession(source, pending)
      expect(await nodes[0].moveGroup(source, groupId)).toBe(false)
      await register(destination, pending, 3)
      expect(await nodes[0].moveGroup(source, groupId)).toBe(false)
      expect(await coordinator.getReplicationGroupState(source, groupId)).toEqual(group)
      expect(await coordinator.getReplicationGroupState(destination, groupId)).toBeNull()
      await register(destination, pending, 4)
      expect(await nodes[0].moveGroup(source, groupId)).toBe(true)
      expect(await coordinator.getReplicationGroupState(destination, groupId)).toMatchObject({
        primaryTerm: 8n,
        durabilityPointSeq: 13n,
        inSyncNodeIds: [ids[0]],
        inSyncSessionLeases: { [ids[0]]: old.lease.id },
        inSyncMajorityTerm: 8n,
      })
      const live = await coordinator.getLiveNodeSession(destination, ids[0])
      expect(live?.lease.id).toBeTruthy()
      expect(live?.lease.id).not.toBe(old.lease.id)
    } finally {
      await coordinator.deregisterNodeSession(destination, pending)
    }
  })
  it('fences an outstanding majority write while moving a private group and preserves its acknowledged rows', async () => {
    const id = 'invoices'
    const source = 'billing'
    const ports = await allocatePorts(3)
    const driver = nodeSqlite()
    const privateNodes = ids.map(() => new Sirannon({ driver }))
    const writers = []
    const engines: ReplicationEngine[] = []
    try {
      for (let i = 0; i < ids.length; i++) {
        const path = join(directory, `${ids[i]}-${id}.sqlite`)
        const db = await privateNodes[i].open(id, path)
        const writer = await driver.open(path)
        writers.push(writer)
        const tracker = new ChangeTracker()
        if (i === 0) {
          await db.execute('CREATE TABLE invoices(id INTEGER PRIMARY KEY, total INTEGER)')
          await tracker.watch(writer, 'invoices')
        }
        const engine = new ReplicationEngine(db, writer, {
          nodeId: ids[i],
          topology: new PrimaryReplicaTopology(i === 0 ? 'primary' : 'replica'),
          transport: new GrpcReplicationTransport({ host: '127.0.0.1', port: ports[i], insecure: true }),
          changeTracker: tracker,
          snapshotConnectionFactory: () => driver.open(path, { readonly: true }),
          coordinator: {
            coordinator: coordinators[i],
            clusterId: source,
            groupId: id,
            replicationEndpoint: `127.0.0.1:${ports[i]}`,
            votingDataBearingNodeIds: ids,
          },
        })
        engines.push(engine)
        await engine.start()
      }
      await until(
        () => engines[0]?.status().coordinator?.inSyncNodeIds.length === 3,
        'All private copies must be in sync',
      )
      await engines[0].execute('INSERT INTO invoices VALUES (1, 25)', undefined, write)
      await until(
        () => ids.every((_, i) => rows(i, id, 'SELECT id FROM invoices').length === 1),
        'Every old copy must contain the receipt',
      )
      await Promise.all(engines.slice(1).map(engine => engine.stop()))
      const pending = engines[0].execute('INSERT INTO invoices VALUES (99, 50)', undefined, write).then(
        () => 'acknowledged',
        (error: Error & { code?: string }) => error.code,
      )
      await until(
        () => rows(0, id, 'SELECT id FROM invoices WHERE id = 99').length === 1,
        'The primary must have committed the outstanding write locally',
      )
      for (const i of [1, 2]) expect(rows(i, id, 'SELECT id FROM invoices WHERE id = 99')).toEqual([])
      expect(await nodes[0].moveGroup(source, id)).toBe(false)
      await coordinators[0].deregisterNodeSession(source, ids[0])
      const original = await coordinators[0].getReplicationGroupState(source, id)
      expect(original?.inSyncNodeIds).toContain(ids[0])
      expect(await nodes[0].moveGroup(source, id)).toBe(true)
      expect(await pending).toBe('STALE_PRIMARY')
      await engines[0].stop()
      expect(await coordinators[0].getReplicationGroupState('warehouse', id)).toMatchObject({
        inSyncNodeIds: original?.inSyncNodeIds,
        inSyncMajorityTerm: original?.primaryTerm,
      })
      expect(await coordinators[0].getReplicationGroupState(source, id)).toMatchObject({
        currentPrimary: null,
        featureLevel: 4,
        retiredToClusterId: 'warehouse',
      })
      expect(await nodes[0].moveGroup(source, id)).toBe(false)
      for (const i of [1, 2, 0]) {
        const db = privateNodes[i].get(id)
        if (!db) throw new Error('Missing invoice database')
        await nodes[i].attach(db, { groupId: id, role: i === 0 ? 'primary' : 'replica', votingDataBearingNodeIds: ids })
      }
      await until(() => synced(id) && primary(id) >= 0, 'All moved copies must prove their positions')
      const moved = privateNodes[primary(id)].get(id)
      if (!moved) throw new Error('Missing promoted invoice database')
      await moved.execute('INSERT INTO invoices VALUES (2, 40)', undefined, write)
      await until(
        () => ids.every((_, i) => rows(i, id, 'SELECT id FROM invoices WHERE id IN (1, 2)').length === 2),
        'Every moved copy must receive the new write',
      )
      for (let i = 0; i < ids.length; i++)
        expect(rows(i, id, 'SELECT id,total FROM invoices WHERE id IN (1, 2) ORDER BY id')).toEqual([
          { id: 1, total: 25 },
          { id: 2, total: 40 },
        ])
    } finally {
      await Promise.allSettled(engines.map(engine => engine.stop()))
      await Promise.allSettled(nodes.map(node => node.detach(id)))
      await Promise.allSettled(writers.map(conn => conn.close()))
      await Promise.allSettled(privateNodes.map(registry => registry.shutdown()))
    }
  })
  it('prevents a released engine from recreating a moved database at its former cluster key', async () => {
    const source = 'closed-accounts'
    const id = 'closed-invoices'
    const nodeId = ids[0]
    const group = { clusterId: source, groupId: id, currentPrimary: { nodeId }, votingDataBearingNodeIds: [nodeId] }
    await coordinators[0].createReplicationGroupState(group)
    expect(await nodes[0].moveGroup(source, id)).toBe(true)
    const retired = await coordinators[0].getReplicationGroupState(source, id)
    expect(retired).toMatchObject({ featureLevel: 4, currentPrimary: null, retiredToClusterId: 'warehouse' })
    const { Sirannon: ReleasedRegistry } = await import('sirannon-db-before-hosting')
    const { betterSqlite3 } = await import('sirannon-db-before-hosting/driver/better-sqlite3')
    const { ReplicationEngine: ReleasedEngine, PrimaryReplicaTopology: ReleasedTopology } = await import(
      'sirannon-db-before-hosting/replication'
    )
    const { createEtcdCoordinator: releasedCoordinator } = await import(
      'sirannon-db-before-hosting/replication/coordinator/etcd'
    )
    const { GrpcReplicationTransport: ReleasedTransport } = await import('sirannon-db-before-hosting/transport/grpc')
    const coordinator = releasedCoordinator({ hosts: endpoints, keyPrefix: namespace, allowInsecure: true })
    const driver = betterSqlite3()
    const registry = new ReleasedRegistry({ driver })
    const path = join(directory, 'retired-invoices.sqlite')
    const db = await registry.open(id, path)
    const writer = await driver.open(path)
    const engine = new ReleasedEngine(db, writer, {
      nodeId,
      topology: new ReleasedTopology('primary'),
      transport: new ReleasedTransport({ host: '127.0.0.1', insecure: true }),
      coordinator: { ...group, coordinator },
    })
    try {
      await expect(engine.start()).rejects.toMatchObject({ code: 'PROTOCOL_VERSION_MISMATCH' })
      expect(await coordinators[0].createReplicationGroupState(group)).toMatchObject({ created: false, state: retired })
      await expect(coordinators[0].setReplicationGroupState(group)).rejects.toMatchObject({ code: 'TOPOLOGY_ERROR' })
      expect(await coordinators[0].getReplicationGroupState(source, id)).toEqual(retired)
    } finally {
      await engine.stop()
      await writer.close()
      await registry.shutdown()
      await coordinator.close()
    }
  })
  it('replicates registry migrations, data backfills, and writes to new tables after a drain', async () => {
    for (const id of tenants)
      for (let i = 0; i < ids.length; i++)
        expect(rows(i, id, 'SELECT id, quantity FROM stock')).toEqual([{ id: 1, quantity: 21 }])
    const sourceHistory = rows(
      0,
      'inventory',
      'SELECT version,name,checksum FROM _sirannon_migrations ORDER BY version',
    )
    expect(sourceHistory.map(row => row.name)).toEqual(history.map(entry => entry.name))
    for (const i of [1, 2]) {
      expect(rows(i, 'inventory', 'SELECT version,name,checksum FROM _sirannon_migrations ORDER BY version')).toEqual(
        sourceHistory,
      )
      expect(rows(i, 'inventory', 'PRAGMA user_version')).toEqual([{ user_version: history.length }])
    }
    const id = tenants[0]
    const first = primary(id)
    const db = registries[first].get(id)
    if (!db) throw new Error('Missing primary database')
    await db.transaction(async tx => {
      await expect(db.close()).rejects.toMatchObject({ code: 'WRITER_HELD_BY_CALLBACK' })
      await tx.execute('CREATE TABLE adjustments(id INTEGER PRIMARY KEY, quantity INTEGER)')
      await db.execute('INSERT INTO adjustments VALUES (1, 21)')
      await expect(db.execute('INSERT OR FAIL INTO adjustments VALUES (2, 0), (1, 0)')).rejects.toThrow()
      await expect(tx.execute('CREATE TABLE rejected(id INTEGER PRIMARY KEY, "item code" TEXT)')).rejects.toThrow()
      expect(await db.queryOne('SELECT quantity FROM adjustments WHERE id = 1')).toEqual({ quantity: 21 })
      await expect(
        db.transaction(async inner => {
          await inner.execute('CREATE TABLE discarded(id INTEGER PRIMARY KEY)')
          await inner.execute('INSERT INTO adjustments VALUES (1, 0)')
        }),
      ).rejects.toThrow()
      await db.execute('UPDATE adjustments SET quantity = 22 WHERE id = 1')
    }, write)
    await until(
      () => ids.every((_, i) => rows(i, id, 'SELECT quantity FROM adjustments')[0]?.quantity === 22),
      'Every copy must commit the writes from the callback',
    )
    for (let i = 0; i < ids.length; i++) {
      expect(rows(i, id, "SELECT name FROM sqlite_schema WHERE name IN ('discarded','rejected')")).toEqual([])
      expect(rows(i, id, 'SELECT id FROM adjustments')).toEqual([{ id: 1 }])
    }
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
    const sql = 'UPDATE stock SET quantity = quantity WHERE id = 1'
    await db.migrate([
      ...migrations,
      migration,
      {
        version: 3,
        name: 'stock_count',
        up: async tx => {
          await tx.execute(sql)
        },
      },
    ])
    const stored = 'SELECT name,checksum FROM _sirannon_migrations WHERE version=3'
    await until(
      () => ids.every((_, i) => rows(i, id, stored)[0]?.checksum === null),
      'Every copy must store the function migration',
    )
    await db.migrate([...migrations, migration, { version: 3, name: 'stock_count', up: sql }])
    const checksum = rows(first, id, stored)[0]?.checksum
    expect(checksum).toMatch(/^[a-f0-9]{16}$/)
    await until(
      () => ids.every((_, i) => rows(i, id, stored)[0]?.checksum === checksum),
      'Every copy must fill the stored migration checksum',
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
  it('replicates a change one byte below the limit and rolls back an oversized change on every write path', async () => {
    const tenant = 'accounts'
    const leader = primary(tenant)
    const source = registries[leader].get(tenant)
    const replica = registries[(leader + 1) % 3].get(tenant)
    if (!source || !replica) throw new Error('Missing accounts database')
    const table = 'attachments'
    await source.execute('CREATE TABLE attachments(id INTEGER PRIMARY KEY, body BLOB)', undefined, write)
    const nodeId = ids[leader]
    const size = (n: number) =>
      ReplicationChange.encode({
        table,
        operation: 'insert',
        rowId: '1',
        primaryKey: { fields: { id: { intValue: 1n } } },
        hlc: '000000000000-0000-' + nodeId,
        txId: randomUUID(),
        nodeId,
        newData: { fields: { id: { intValue: 1n }, body: { blobValue: Buffer.alloc(n) } } },
        oldData: undefined,
        ddlStatement: '',
      }).finish().length
    const base = 4095 - (size(2048) - 2048)
    expect(size(base)).toBe(4095)
    expect(size(base + 2)).toBe(4097)
    const insert = 'INSERT INTO attachments VALUES (?, ?)'
    await source.execute(insert, [1, Buffer.alloc(base, 19)], write)
    const body = Buffer.alloc(base + 2, 37)
    const rejected = { code: 'REPLICATION_ERROR' }
    await expect(source.execute(insert, [2, body])).rejects.toMatchObject(rejected)
    await expect(
      source.executeBatch(insert, [
        [2, Buffer.alloc(1)],
        [3, body],
      ]),
    ).rejects.toMatchObject(rejected)
    await expect(
      source.transaction(async tx => {
        await tx.execute(insert, [2, Buffer.alloc(1)])
        await tx.execute(insert, [3, body])
      }),
    ).rejects.toMatchObject(rejected)
    await expect(replica.execute(insert, [2, body])).rejects.toMatchObject(rejected)
    await expect(replica.execute('CREATE TABLE local_only(id INTEGER PRIMARY KEY)')).rejects.toMatchObject({
      code: 'STALE_PRIMARY',
    })
    await expect(
      source.migrate([
        ...migrations,
        {
          version: 2,
          name: 'backfill',
          up: async tx => {
            await tx.execute(insert, [2, body])
          },
        },
      ]),
    ).rejects.toMatchObject(rejected)
    await until(
      () => ids.every((_, i) => rows(i, tenant, 'SELECT COUNT(*) AS n FROM attachments')[0].n === 1),
      'Every replica must store the admitted change',
    )
    for (let i = 0; i < ids.length; i++) {
      expect(
        rows(i, tenant, 'SELECT id,length(body) AS bytes,hex(substr(body,1,1)) AS first FROM attachments'),
      ).toEqual([{ id: 1, bytes: base, first: '13' }])
      expect(rows(i, tenant, 'PRAGMA user_version')[0].user_version).toBe(1)
    }
    const existing = await registries[leader].open('imported', join(directory, 'imported.sqlite'))
    await existing.execute('CREATE TABLE documents(body BLOB)')
    await existing.execute('INSERT INTO documents VALUES (?)', [Buffer.alloc(4097)])
    await expect(
      nodes[leader].attach(existing, {
        groupId: 'imported',
        role: 'primary',
        votingDataBearingNodeIds: ids,
        maxChangeBytes: 4096,
      }),
    ).rejects.toMatchObject(rejected)
    expect(nodes[leader].database('imported')).toBeUndefined()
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
