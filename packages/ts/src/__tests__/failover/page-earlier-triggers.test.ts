import { randomUUID } from 'node:crypto'
import { join } from 'node:path'
import { Sirannon } from 'sirannon-db-before-commit-versions'
import { betterSqlite3 } from 'sirannon-db-before-commit-versions/driver/better-sqlite3'
import { ReplicationNode } from 'sirannon-db-before-commit-versions/replication'
import { createEtcdCoordinator } from 'sirannon-db-before-commit-versions/replication/coordinator/etcd'
import { expect, it } from 'vitest'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { clusterId, ids, onEtcd, pageCluster } from './page-cluster.js'
import { readRowsInSeparateProcess } from './read-rows.js'
import { all, everyCopyInSync, groupPreferring, stopAll, writerAmong } from './takeover-scenarios.js'

const INSERT_JSON = "INSERT INTO items (label) VALUES (json_object('size', 5))"
const JSON_TEXT = '{"size":5}'

async function writeWithEarlierVersion(hosts: string[], keyPrefix: string, groupId: string, directory: string) {
  const driver = betterSqlite3({ rowCounts: true, sqliteBindingPath: builtSirannonSqliteBindingPath() ?? undefined })
  const stops: (() => Promise<unknown>)[] = []
  try {
    const engines: Awaited<ReturnType<ReplicationNode['attach']>>[] = []
    for (const [i, nodeId] of ids.entries()) {
      const coordinator = createEtcdCoordinator({ hosts, keyPrefix, allowInsecure: true })
      stops.unshift(() => coordinator.close())
      const registry = new Sirannon({ driver, writerPoolSize: 1 })
      stops.unshift(() => registry.shutdown())
      const node = new ReplicationNode({
        nodeId,
        clusterId,
        coordinator,
        driver,
        transport: { host: '127.0.0.1', insecure: true },
        controller: { tickIntervalMs: 100 },
        sessionTtlMs: 3500,
      })
      await node.start()
      stops.unshift(() => node.stop())
      const db = await registry.open(groupId, join(directory, `${nodeId}.db`), { replicated: true })
      const role = i === 0 ? 'primary' : 'replica'
      engines.push(await node.attach(db, { groupId, role, votingDataBearingNodeIds: ids, featureLevel: 6 }))
    }
    await expect
      .poll(() => engines.every(e => e.status().coordinator?.inSyncNodeIds.length === ids.length), { timeout: 15_000 })
      .toBe(true)
    await engines[0].execute('CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)', [], all)
    await engines[0].execute(INSERT_JSON, [], all)
  } finally {
    for (const stop of stops) await stop()
  }
}

function loggedLabels(directory: string, nodeId: string): unknown[] {
  const rows = readRowsInSeparateProcess(
    join(directory, `${nodeId}.db`),
    "SELECT new_data FROM _sirannon_changes WHERE table_name = 'items' ORDER BY seq",
  ) as { new_data: string }[]
  return rows.map(row => JSON.parse(row.new_data).label)
}

it.skipIf(!builtSirannonSqliteBindingPath())(
  'records the text of a JSON function as a string on every copy after a group of version 0.5.8 upgrades',
  () =>
    onEtcd(async (directory, hosts) => {
      const keyPrefix = randomUUID()
      const groupId = groupPreferring(ids[0])
      await writeWithEarlierVersion(hosts, keyPrefix, groupId, directory)
      expect(loggedLabels(directory, ids[0])).toEqual([{ size: 5 }])

      const cluster = pageCluster(hosts, keyPrefix, groupId, directory)
      try {
        await Promise.all(ids.map((_, i) => cluster.openNode(i)))
        const writer = await writerAmong(cluster, [0, 1, 2])
        await everyCopyInSync(cluster)
        const { database } = cluster.engines[writer]
        await cluster.engines[writer].execute(INSERT_JSON, [], all)
        expect(loggedLabels(directory, ids[writer])).toEqual([{ size: 5 }, JSON_TEXT])
        const received: unknown[] = []
        await database.watch('items')
        database.on('items').subscribe(event => received.push(event.row.label))
        await cluster.engines[writer].execute(INSERT_JSON, [], all)
        await cluster.until(() => received.length > 0)
        expect(new Set(received)).toEqual(new Set([JSON_TEXT]))
      } finally {
        await stopAll(cluster)
      }
      for (const nodeId of ids) {
        expect(loggedLabels(directory, nodeId)).toEqual([{ size: 5 }, JSON_TEXT, JSON_TEXT])
      }
    }),
)
