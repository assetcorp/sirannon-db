import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { setTimeout as delay } from 'node:timers/promises'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { ChangeTracker } from '../../core/cdc/change-tracker.js'
import { Sirannon } from '../../core/sirannon.js'
import { nodeSqlite } from '../../drivers/node/index.js'
import { createEtcdCoordinator } from '../../replication/coordinator/etcd.js'
import { ReplicationEngine } from '../../replication/engine.js'
import { ReplicationNode } from '../../replication/node.js'
import { PrimaryReplicaTopology } from '../../replication/topology/primary-replica.js'
import { ReplicationChange } from '../../transport/grpc/generated/replication.js'
import { GrpcReplicationTransport } from '../../transport/grpc/index.js'
import {
  allocatePorts,
  cleanupRunResources,
  failoverRunPrefix,
  startEtcdCluster,
  waitForEtcdHealthy,
} from './docker.js'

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
      const previous = statements.engine.status().coordinator?.primaryTerm ?? 0n
      try {
        await coordinator.deregisterNodeSession(clusterId, nodeId)
        await until(
          () => (statements.engine.status().coordinator?.primaryTerm ?? 0n) > previous,
          'The free group must renew its term',
        )
        expect(billing.engine.status().health).toMatchObject({ state: 'failing_over', canWrite: false })
        await statements.db.execute('INSERT INTO receipts VALUES (2)', undefined, write)
      } finally {
        release()
      }
      expect(await held).toBe('STALE_PRIMARY')
      await until(
        () => (billing.engine.status().coordinator?.primaryTerm ?? 0n) > previous,
        'The held group must renew its term',
      )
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
  it('moves an existing private group without losing an acknowledged write', async () => {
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
      await Promise.all(engines.map(engine => engine.stop()))
      expect(await nodes[0].moveGroup(source, id)).toBe(true)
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
        () => ids.every((_, i) => rows(i, id, 'SELECT id FROM invoices').length === 2),
        'Every moved copy must receive the new write',
      )
      for (let i = 0; i < ids.length; i++)
        expect(rows(i, id, 'SELECT id,total FROM invoices ORDER BY id')).toEqual([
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
