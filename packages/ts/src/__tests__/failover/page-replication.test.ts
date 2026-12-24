import { spawnSync } from 'node:child_process'
import { randomBytes, randomUUID } from 'node:crypto'
import { copyFile, readdir, rm, stat } from 'node:fs/promises'
import { join } from 'node:path'
import { backup, DatabaseSync } from 'node:sqlite'
import { setTimeout as delay } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import { expect, it } from 'vitest'
import { Sirannon } from '../../core/sirannon.js'
import { betterSqlite3 } from '../../drivers/better-sqlite3/index.js'
import { createEtcdCoordinator } from '../../replication/coordinator/etcd.js'
import type { ReplicationEngine } from '../../replication/engine.js'
import { ReplicationPool } from '../../replication/replication-pool.js'
import { authenticateSession, DATABASE_ID, deviceChange, push, wireBatch } from '../e2e/device-sync-server/harness.js'
import { listenOnLoopback } from '../e2e/lib/listening-server.js'
import { readWithIndependentAegis } from '../helpers/independent-aegis.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { AuthorityReadHold } from './authority-read-hold.js'
import { clusterId, ids, onEtcd, pageCluster, preferredVoter } from './page-cluster.js'

const binding = builtSirannonSqliteBindingPath()
const all = { writeConcern: { level: 'all', timeoutMs: 8000 } } as const
const groupId = DATABASE_ID
const slowCopyBytesPerSecond = 4 * 1024 * 1024
const REPLICA_RESUME_ROUNDS_MS = 2500

it.skipIf(!binding)('keeps confirmed writes after failover and a crash with a voter offline', () => onEtcd(replicate))

it.skipIf(!binding)('continues to replicate rows when a different key prevents the upgrade', () =>
  onEtcd((directory, hosts) => replicate(directory, hosts, true)),
)

it.skipIf(!binding)('reopens idle databases at the last confirmed page after a promotion', () => onEtcd(reopen))

it.skipIf(!binding)('promotes a replica that opened before the pool created its group at level 6', () =>
  onEtcd((directory, hosts) => reopen(directory, hosts, 6)),
)

it.skipIf(!binding)('copies an uploaded database by page after the first primary restarts', () => onEtcd(upload))

it.skipIf(!binding)('keeps serving reads and confirming writes while a new voter copies the database', () =>
  onEtcd(copyUnderLoad),
)

it.skipIf(!binding)('confirms writes on all three files while both replicas copy the compacted database', () =>
  onEtcd(compact),
)

it.skipIf(!binding)('keeps confirmed writes when the primary stops during a live compaction', () =>
  onEtcd((directory, hosts) => compact(directory, hosts, 'stop')),
)

it.skipIf(!binding)('keeps the live files writable when a replica loses the compacted copy', () =>
  onEtcd((directory, hosts) => compact(directory, hosts, 'remove')),
)

it.skipIf(!binding)('preserves rowids during live compaction on a plaintext primary', () =>
  onEtcd((directory, hosts) => compact(directory, hosts, undefined, true)),
)

it.skipIf(!binding)('upgrades and replicates pages through an engine that stopped and started again', () =>
  onEtcd(restartEngine),
)

it.skipIf(!binding)('repairs a restarted primary whose file lost its pages and serves writes again', () =>
  onEtcd(emptyPrimary),
)

it.skipIf(!binding)('keeps a group at level 5 while one member lacks Sirannon SQLite', () => onEtcd(unpatchedMember))

it.skipIf(!binding)(
  'accepts writes again after every session lapses and both replicas reconnect before the primary reads its group',
  () => onEtcd(reconnectBeforeProof),
)

it.skipIf(!binding)(
  'keeps a confirmed write that the primary lost when both replicas reconnect before the primary reads its group',
  () => onEtcd((directory, hosts) => reconnectBeforeProof(directory, hosts, true)),
)

async function reconnectBeforeProof(directory: string, hosts: string[], losesWrite = false) {
  const keyPrefix = randomUUID()
  const { coordinators, engines, nodes, interceptCoordinator, openNode, stop, until } = pageCluster(
    hosts,
    keyPrefix,
    groupId,
    directory,
  )
  const home = ids.indexOf(preferredVoter(groupId))
  const replicas = [...ids.keys()].filter(i => i !== home)
  const homeFile = join(directory, `${ids[home]}.db`)
  const olderFile = join(directory, 'older-copy.db')
  const reads = new AuthorityReadHold(`${keyPrefix}/clusters/${clusterId}`, groupId)
  interceptCoordinator(home, reads.intercept)
  const lapse = (i: number) => coordinators[i].deregisterNodeSession(clusterId, ids[i])
  const inSync = () =>
    engines.every(e => e.status().health.canRead && e.status().coordinator?.inSyncNodeIds.length === ids.length)
  const homeWrites = () => engines[home].status().health.canWrite
  const primary = () => engines.find(e => e.status().health.canWrite)
  try {
    await openNode(0, 6)
    await openNode(1)
    await openNode(2)
    await until(() => inSync() && homeWrites())
    await engines[home].execute('CREATE TABLE deliveries (id INTEGER PRIMARY KEY)', undefined, all)
    await engines[home].execute('INSERT INTO deliveries VALUES (1)', undefined, all)
    if (losesWrite) {
      const source = new DatabaseSync(homeFile, { readOnly: true })
      await backup(source, olderFile).finally(() => source.close())
    }
    await engines[home].execute('INSERT INTO deliveries VALUES (2)', undefined, all)

    if (losesWrite) {
      await Promise.all(replicas.map(stop))
      await stop(home)
      for (const suffix of ['-wal', '-shm']) await rm(homeFile + suffix, { force: true })
      await copyFile(olderFile, homeFile)
      await openNode(home)
      await reads.configure('hold')
    } else {
      await reads.configure('hold')
      await Promise.all(replicas.map(lapse))
    }
    await lapse(home)
    await until(async () => (await reads.configure('count')) === 1)
    if (losesWrite) await Promise.all(replicas.map(i => openNode(i)))
    await until(() => engines[home].status().peers.filter(peer => peer.connected).length === replicas.length)
    await delay(REPLICA_RESUME_ROUNDS_MS)
    const group = await coordinators[home].getReplicationGroupState(clusterId, groupId)
    expect([group?.currentPrimary?.nodeId, group?.repairingNodeIds]).toEqual([ids[home], []])
    expect(primary()).toBeUndefined()

    await reads.configure('release')
    await until(() => {
      if (losesWrite && homeWrites()) throw new Error('The primary accepts writes without a confirmed write')
      return primary() !== undefined
    })
    expect(homeWrites()).toBe(!losesWrite)
    await until(() => inSync() && homeWrites())
    await engines[home].execute('INSERT INTO deliveries VALUES (3)', undefined, all)
    for (const id of ids) {
      const file = new DatabaseSync(join(directory, `${id}.db`), { readOnly: true })
      try {
        expect(file.prepare('SELECT id FROM deliveries ORDER BY id').all()).toEqual([{ id: 1 }, { id: 2 }, { id: 3 }])
      } finally {
        file.close()
      }
    }
  } finally {
    await reads.configure('release')
    await Promise.allSettled(nodes.map((_, i) => stop(i)))
  }
}

async function restartEngine(directory: string, hosts: string[]) {
  const key = randomBytes(32)
  const { coordinators, engines, nodes, openNode, stop, until } = pageCluster(
    hosts,
    randomUUID(),
    groupId,
    directory,
    key,
  )
  const sql = 'SELECT stock FROM inventory WHERE id = 1'
  const settled = () =>
    engines[0].status().health.canWrite &&
    engines.every(e => e.status().health.canRead && e.status().coordinator?.inSyncNodeIds.length === 3)
  try {
    for (let i = 0; i < ids.length; i++) await openNode(i)
    await until(settled)
    await engines[0].execute('CREATE TABLE inventory (id INTEGER PRIMARY KEY, stock INTEGER)', undefined, all)
    await engines[0].execute('INSERT INTO inventory VALUES (1, 21)', undefined, all)
    await engines[1].stop()
    await engines[1].start()
    await until(settled)
    await coordinators[0].raiseFeatureLevel({ clusterId, groupId, featureLevel: 6 })
    await until(
      async () => (await coordinators[0].getReplicationGroupState(clusterId, groupId))?.featureLevel === 6 && settled(),
    )
    await engines[1].stop()
    await engines[1].start()
    await until(settled)
    await engines[0].execute('UPDATE inventory SET stock = 12 WHERE id = 1', undefined, all)
    for (const id of ids)
      expect(readWithIndependentAegis(join(directory, `${id}.db`), key, sql)).toEqual([{ stock: 12 }])
  } finally {
    await Promise.allSettled(nodes.map((_, i) => stop(i)))
  }
}

async function emptyPrimary(directory: string, hosts: string[]) {
  const key = randomBytes(32)
  const keyPrefix = randomUUID()
  const { engines, nodes, openNode, stop, until } = pageCluster(hosts, keyPrefix, groupId, directory, key)
  const operator = createEtcdCoordinator({ hosts, keyPrefix, allowInsecure: true })
  const [first, second, third] = ids
  const majority = { writeConcern: { level: 'majority', timeoutMs: 8000 } } as const
  const sql = 'SELECT stock FROM inventory WHERE id = 1'
  const group = () => operator.getReplicationGroupState(clusterId, groupId)
  try {
    await openNode(0, 6)
    await openNode(1)
    await openNode(2)
    await until(
      () =>
        engines[0].status().health.canWrite && engines.every(e => e.status().coordinator?.inSyncNodeIds.length === 3),
    )
    await engines[0].execute('CREATE TABLE inventory (id INTEGER PRIMARY KEY, stock INTEGER)', undefined, all)
    await engines[0].execute('INSERT INTO inventory VALUES (1, 21)', undefined, all)
    await stop(2)
    await operator.updateNodeMaintenance({ clusterId, groupId, nodeId: third, repairing: true })
    await engines[0].execute('UPDATE inventory SET stock = 22 WHERE id = 1', undefined, majority)
    await stop(0)
    await until(async () => engines[1].status().health.canWrite && (await group())?.inSyncNodeIds.join() === second)
    await stop(1)
    for (const name of await readdir(directory))
      if (name.startsWith(`${second}.db`)) await rm(join(directory, name), { force: true })
    await openNode(1)
    await until(async () => (await group())?.repairingNodeIds.includes(second) === true)
    expect(engines[1].status().health.canWrite).toBe(false)
    await openNode(0)
    await until(async () => {
      const state = await group()
      return (
        engines[0].status().health.canWrite &&
        state?.currentPrimary?.nodeId === first &&
        state.inSyncNodeIds.includes(second) &&
        !state.repairingNodeIds.includes(second)
      )
    })
    await engines[0].execute('UPDATE inventory SET stock = 23 WHERE id = 1', undefined, majority)
    for (const id of [first, second])
      expect(readWithIndependentAegis(join(directory, `${id}.db`), key, sql)).toEqual([{ stock: 23 }])
  } finally {
    await Promise.allSettled(nodes.map((_, i) => stop(i)))
    await operator.close()
  }
}

async function unpatchedMember(directory: string, hosts: string[]) {
  const { coordinators, drivers, engines, nodes, openNode, stop, until } = pageCluster(
    hosts,
    randomUUID(),
    groupId,
    directory,
  )
  drivers[2] = betterSqlite3()
  const readStock = (id: string) => {
    const file = new DatabaseSync(join(directory, `${id}.db`), { readOnly: true })
    try {
      return file.prepare('SELECT stock FROM inventory WHERE id = 1').all()
    } finally {
      file.close()
    }
  }
  try {
    for (let i = 0; i < ids.length; i++) await openNode(i)
    await until(
      () =>
        engines[0].status().health.canWrite && engines.every(e => e.status().coordinator?.inSyncNodeIds.length === 3),
    )
    const levels = await Promise.all(ids.map(id => coordinators[0].getLiveNodeSession(clusterId, id)))
    expect(levels.map(session => session?.featureLevel)).toEqual([6, 6, 5])
    await expect(coordinators[0].raiseFeatureLevel({ clusterId, groupId, featureLevel: 6 })).rejects.toThrow()
    const state = await coordinators[0].getReplicationGroupState(clusterId, groupId)
    expect([state?.featureLevel, state?.pageUpgrade]).toEqual([5, undefined])
    await engines[0].execute('CREATE TABLE inventory (id INTEGER PRIMARY KEY, stock INTEGER)', undefined, all)
    await engines[0].execute('INSERT INTO inventory VALUES (1, 21)', undefined, all)
    for (const id of ids) expect(readStock(id)).toEqual([{ stock: 21 }])
  } finally {
    await Promise.allSettled(nodes.map((_, i) => stop(i)))
  }
}

async function compact(directory: string, hosts: string[], interrupt?: 'stop' | 'remove', plaintext = false) {
  const key = plaintext ? undefined : randomBytes(32)
  const { startNode, openNode, stop, registries, nodes, engines, until, errors } = pageCluster(
    hosts,
    randomUUID(),
    groupId,
    directory,
    key,
  )
  const files = ids.map(id => join(directory, `${id}.db`))
  const sql = 'SELECT stock, (SELECT count(*) FROM audit) AS updates FROM inventory WHERE id = 1'
  const update = 'UPDATE inventory SET stock = stock + 1 WHERE id = 1'
  const incoming = async () => {
    const entries = await readdir(directory)
    return Promise.all(
      ids.slice(1).map(async id => {
        const file = entries.find(name => name.startsWith(`${id}.db.pages-incoming-`) && name.endsWith('.part'))
        return file && (await stat(join(directory, file), { bigint: true }).catch(() => undefined))?.ino
      }),
    )
  }
  try {
    const { registry } = await startNode(0)
    const source = await registry.open(groupId, files[0], { encryption: key && { key: () => Uint8Array.from(key) } })
    await source.execute('CREATE TABLE photos (id INTEGER PRIMARY KEY, content BLOB)')
    await source.execute('INSERT INTO photos VALUES (1, zeroblob(8388608)), (2, zeroblob(25165824))')
    await source.execute('DELETE FROM photos WHERE id = 1')
    await source.execute('CREATE TABLE inventory (id INTEGER PRIMARY KEY, stock INTEGER)')
    await source.execute('CREATE TABLE audit (stock INTEGER)')
    await source.execute(
      'CREATE TRIGGER record_stock AFTER UPDATE ON inventory BEGIN INSERT INTO audit VALUES (NEW.stock); END',
    )
    await source.watch('inventory')
    await source.execute('INSERT INTO inventory VALUES (1, 0)')
    await stop(0)
    await openNode(0, 6, {
      maxPendingBatches: plaintext ? 1 : undefined,
      maxCompactionBytesPerSecond: slowCopyBytesPerSecond,
    })
    await openNode(1)
    await openNode(2)
    await until(() =>
      engines.every(e => e.status().health.canRead && e.status().coordinator?.inSyncNodeIds.length === 3),
    )
    const primary = registries[0].get(groupId)
    const replica = registries[1].get(groupId)
    if (!primary || !replica) throw new Error('The group closed')
    await expect(replica.compact()).rejects.toMatchObject({ code: 'REPLICATION_ACTIVE' })
    const before = await Promise.all(files.map(file => stat(file)))
    const copying = primary.compact()
    await expect(primary.compact()).rejects.toMatchObject({ code: 'COMPACTION_IN_PROGRESS' })
    const during = await Promise.race([
      copying.then(() => {
        throw new Error('The replicas skipped the copy')
      }),
      until(async () => (await incoming()).every(Boolean)).then(incoming),
    ])
    await primary.execute(update, undefined, all)
    for (const engine of engines) expect(await engine.query(sql)).toEqual([{ stock: 1, updates: 1 }])
    expect(await incoming()).toEqual(during)
    if (interrupt === 'remove') {
      const file = (await readdir(directory)).find(
        name => name.startsWith(`${ids[1]}.db.pages-incoming-`) && name.endsWith('.part'),
      )
      if (!file) throw new Error('The incoming file is missing')
      const rejected = expect(copying).rejects.toThrow()
      await rm(join(directory, file))
      await rejected
      await until(async () => !(await readdir(directory)).some(name => name.includes('.pages-incoming-')))
      await primary.execute(update, undefined, all)
      for (const [i, engine] of engines.entries()) {
        expect((await stat(files[i])).ino).toBe(before[i].ino)
        expect(await engine.query(sql)).toEqual([{ stock: 2, updates: 2 }])
      }
      return
    }
    if (interrupt === 'stop') {
      const rejected = expect(copying).rejects.toThrow()
      await stop(0)
      await rejected
      const survivors = engines.slice(1)
      await until(() => {
        const nodes = survivors.map(engine => engine.status())
        const primary = nodes.find(node => node.health.canWrite)
        return (
          !!primary &&
          nodes.every(node => node.health.canRead && node.coordinator?.currentPrimary?.nodeId === primary.nodeId)
        )
      })
      await until(async () => !(await readdir(directory)).some(name => name.includes('.pages-incoming-')))
      for (const [i, engine] of survivors.entries()) {
        expect((await stat(files[i + 1])).ino).toBe(before[i + 1].ino)
        expect(await engine.query(sql)).toEqual([{ stock: 1, updates: 1 }])
      }
      return
    }
    let finished = false
    let stock = 1
    const [result] = await Promise.all([
      copying.finally(() => {
        finished = true
      }),
      (async () => {
        const burst = Array.from({ length: 24 }, () => primary.transaction(tx => tx.execute(update), all))
        await Promise.all(burst)
        stock += burst.length
        while (!finished) {
          await primary.execute(update, undefined, all)
          stock++
        }
      })(),
    ])
    expect(result.bytesAfter).toBeLessThan(result.bytesBefore)
    for (const [i, file] of files.entries()) {
      const after = await stat(file, { bigint: true })
      expect(Number(after.size)).toBeLessThan(before[i].size)
      if (i) expect(after.ino).toBe(during[i - 1])
      if (key) expect(readWithIndependentAegis(file, key, sql)).toEqual([{ stock, updates: stock }])
      expect(await engines[i].query('SELECT rowid,stock FROM audit ORDER BY rowid')).toEqual(
        Array.from({ length: stock }, (_, i) => ({ rowid: i + 1, stock: i + 1 })),
      )
    }
    await primary.execute(update, undefined, all)
    stock++
    for (const engine of engines) expect(await engine.query(sql)).toEqual([{ stock, updates: stock }])
    await stop(0)
    const survivors = engines.slice(1)
    await until(() => survivors.some(engine => engine.status().health.canWrite))
    const promoted = survivors.find(engine => engine.status().health.canWrite)
    if (!promoted) throw new Error('No primary after compaction')
    await promoted.execute(update, undefined, { writeConcern: { level: 'majority', timeoutMs: 8000 } })
    stock++
    for (const engine of survivors) expect(await engine.query(sql)).toEqual([{ stock, updates: stock }])
  } catch (error) {
    throw new Error([...errors].join(', ') || 'Compaction failed', { cause: error })
  } finally {
    await Promise.allSettled(nodes.map((_, i) => stop(i)))
  }
}

async function copyUnderLoad(directory: string, hosts: string[]) {
  const key = randomBytes(32)
  const { startNode, openNode, stop, nodes, engines, errors, until } = pageCluster(
    hosts,
    randomUUID(),
    groupId,
    directory,
    key,
  )
  const sql = 'SELECT stock FROM inventory WHERE id = 1'
  try {
    const { registry, nodeId } = await startNode(0)
    const db = await registry.open(groupId, join(directory, `${nodeId}.db`), {
      encryption: { key: () => Uint8Array.from(key) },
    })
    await db.execute('CREATE TABLE photos (id INTEGER PRIMARY KEY, content BLOB)')
    await db.execute('INSERT INTO photos VALUES (1, zeroblob(25165824))')
    await db.execute('CREATE TABLE inventory (id INTEGER PRIMARY KEY, stock INTEGER)')
    await db.watch('inventory')
    await db.execute('INSERT INTO inventory VALUES (1, 0)')
    await stop(0)
    await openNode(0, 6, { maxCopyBytesPerSecond: slowCopyBytesPerSecond })
    await openNode(1)
    await until(() => engines[0].status().coordinator?.inSyncNodeIds.length === 2)
    await openNode(2)
    let incoming: bigint | undefined
    await until(async () => {
      const path = (await readdir(directory)).find(
        name => name.startsWith(`${ids[2]}.db.pages-incoming-`) && name.endsWith('.part'),
      )
      if (!path) return false
      incoming = (await stat(join(directory, path), { bigint: true }).catch(() => undefined))?.ino
      return incoming !== undefined
    })
    expect(engines[2].status().health.canRead).toBe(false)
    for (let stock = 1; stock <= 24; stock++) {
      await engines[0].execute('UPDATE inventory SET stock = stock + 1 WHERE id = 1', undefined, {
        writeConcern: { level: 'majority', timeoutMs: 3000 },
      })
      for (const engine of engines.slice(0, 2)) expect(await engine.query(sql)).toEqual([{ stock }])
    }
    await until(() =>
      engines.every(e => e.status().health.canRead && e.status().coordinator?.inSyncNodeIds.length === 3),
    )
    expect((await stat(join(directory, `${ids[2]}.db`), { bigint: true })).ino).toBe(incoming)
    for (const id of ids)
      expect(readWithIndependentAegis(join(directory, `${id}.db`), key, sql)).toEqual([{ stock: 24 }])
    expect([...errors].filter(error => error.includes('out of date') || error.includes('copy log'))).toEqual([])
  } finally {
    await Promise.allSettled(nodes.map((_, i) => stop(i)))
  }
}

async function upload(directory: string, hosts: string[]) {
  const key = randomBytes(32)
  const { startNode, openNode, stop, nodes, coordinators, engines, until } = pageCluster(
    hosts,
    randomUUID(),
    groupId,
    directory,
    key,
  )
  const bytes = 2 * 1024 * 1024 + 17
  const content = randomBytes(bytes)
  const sql = 'SELECT stock, length(content) AS bytes FROM inventory JOIN documents USING (id)'
  try {
    const { registry, node, nodeId } = await startNode(0)
    const unverified = {
      clusterId,
      groupId,
      featureLevel: 6,
      currentPrimary: { nodeId },
      primaryTerm: 1n,
      votingDataBearingNodeIds: ids,
      inSyncNodeIds: [nodeId],
    }
    await expect(coordinators[0].createReplicationGroupState(unverified)).rejects.toThrow(RangeError)
    const unsupported = new Sirannon({ driver: betterSqlite3() })
    try {
      const file = await unsupported.open(groupId, join(directory, 'stock.db'), { replicated: true })
      await expect(
        node.attach(file, { groupId, role: 'primary', featureLevel: 6, votingDataBearingNodeIds: ids }),
      ).rejects.toMatchObject({ code: 'REPLICATION_ERROR' })
    } finally {
      await unsupported.shutdown()
    }
    expect(await coordinators[0].getReplicationGroupState(clusterId, groupId)).toBeNull()
    const source = await registry.open(groupId, join(directory, `${nodeId}.db`), {
      encryption: { key: () => Uint8Array.from(key) },
    })
    await source.execute('CREATE TABLE documents (id INTEGER PRIMARY KEY, content BLOB)')
    await source.execute('INSERT INTO documents VALUES (1, ?)', [content])
    await source.execute('CREATE TABLE inventory (id INTEGER PRIMARY KEY, stock INTEGER)')
    await source.watch('inventory')
    await source.execute('INSERT INTO inventory VALUES (1, 21)')
    await stop(0)

    await openNode(0, 6)
    const first = await coordinators[0].getReplicationGroupState(clusterId, groupId)
    expect(first?.featureLevel).toBe(6)
    expect(first?.inSyncNodeIds).toEqual([nodeId])
    expect(first?.pageUpgrade).toBeUndefined()
    expect(first?.pageSnapshotId).toMatch(/^[a-f0-9]{32}$/)
    expect(first?.durabilityCommitId).toBe(first?.pageSnapshotId)
    expect(first?.durabilityPointSeq).toBe(1n)
    await stop(0)
    await openNode(0)
    await openNode(1)
    await openNode(2)
    await until(
      () =>
        engines[0].status().health.canWrite && engines.every(e => e.status().coordinator?.inSyncNodeIds.length === 3),
    )
    const current = await coordinators[0].getReplicationGroupState(clusterId, groupId)
    expect(current?.pageSnapshotId).toBe(first?.pageSnapshotId)
    await engines[0].execute('UPDATE inventory SET stock = 12 WHERE id = 1', undefined, all)
    for (const engine of engines) expect(await engine.query(sql)).toEqual([{ stock: 12, bytes }])
    for (const id of ids) {
      const file = join(directory, `${id}.db`)
      if (id !== nodeId) {
        const files = (await readdir(directory)).filter(name => name.startsWith(`${id}.db`))
        const sizes = await Promise.all(files.map(async name => (await stat(join(directory, name))).size))
        expect(sizes.reduce((sum, size) => sum + size, 0)).toBeLessThan(2 * bytes)
      }
      expect(readWithIndependentAegis(file, key, sql)).toEqual([{ stock: 12, bytes }])
      const [row] = readWithIndependentAegis<{ content: Buffer }>(file, key, 'SELECT content FROM documents')
      expect(row.content.equals(content)).toBe(true)
    }
  } finally {
    await Promise.allSettled(nodes.map((_, i) => stop(i)))
  }
}

async function reopen(directory: string, hosts: string[], featureLevel?: 6) {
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
                replication: { role: i ? 'replica' : 'primary', votingDataBearingNodeIds: ids, featureLevel },
              },
      })
      pools.push(pool)
      await pool.start()
    }
    if (featureLevel === 6) await pools[1].withDatabase(groupId, async () => {})
    await pools[0].withDatabase(groupId, async engine => {
      await until(() => engine.status().health.canWrite && engine.status().coordinator?.inSyncNodeIds.length === 3)
      await engine.execute('CREATE TABLE inventory (id INTEGER PRIMARY KEY, stock INTEGER)', undefined, all)
      if (!featureLevel) await coordinators[0].raiseFeatureLevel({ clusterId, groupId, featureLevel: 6 })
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
    await openNode(0)
    await openNode(1, 6)
    await openNode(2)
    expect((await coordinators[0].getReplicationGroupState(clusterId, groupId))?.featureLevel).toBe(5)
    await until(
      () =>
        engines[0].status().health.canWrite && engines.every(e => e.status().coordinator?.inSyncNodeIds.length === 3),
    )
    const writer = engines[0]
    const survivors = engines.filter(e => e !== writer)
    await writer.execute('CREATE TABLE inventory (id INTEGER PRIMARY KEY, stock INTEGER)', undefined, all)
    await writer.execute('INSERT INTO inventory VALUES (1, 21)', undefined, all)
    await expect(registries[0].get(groupId)?.compact()).rejects.toMatchObject({ code: 'REPLICATION_ACTIVE' })
    operation = 'switch to page replication'
    const pending = await coordinators[0].raiseFeatureLevel({ clusterId, groupId, featureLevel: 6 })
    expect(pending?.pageUpgrade?.id).toBeTruthy()
    if (differentKey) {
      await until(async () => {
        const state = await coordinators[0].getReplicationGroupState(clusterId, groupId)
        return (
          state?.featureLevel === 5 &&
          !state.pageUpgrade &&
          engines.every(e => e.status().health.canRead && e.status().coordinator?.inSyncNodeIds.length === 3)
        )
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
    operation = 'compact the upgraded group'
    await catalogue.compact()
    await pushLabels(writer, batch, 0)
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
