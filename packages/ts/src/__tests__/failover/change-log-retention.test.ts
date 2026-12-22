import { randomUUID } from 'node:crypto'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import BetterSqlite3 from 'better-sqlite3'
import { expect, it } from 'vitest'
import { DATABASE_ID } from '../e2e/device-sync-server/harness.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { ids, onEtcd, pageCluster, preferredVoter } from './page-cluster.js'

const binding = builtSirannonSqliteBindingPath()
const majority = { writeConcern: { level: 'majority', timeoutMs: 8000 } } as const
const RETENTION = { cdcRetention: 400, cdcPollInterval: 5 }
const LONGER_THAN_RETENTION_MS = 2_500

function numbers(path: string, sql: string): number[] {
  const connection = new BetterSqlite3(path, { readonly: true, nativeBinding: binding ?? undefined })
  try {
    return connection
      .prepare<[], { value: number }>(sql)
      .all()
      .map(row => row.value)
  } finally {
    connection.close()
  }
}

it.skipIf(!binding).each([
  { copies: 'rows', featureLevel: 5, heldForAbsentCopy: 10 },
  { copies: 'pages', featureLevel: 6, heldForAbsentCopy: 0 },
] as const)(
  'empties the change log of every copy of a group that replicates $copies, before and after each promotion, and loses no change for an absent copy',
  ({ featureLevel, heldForAbsentCopy }) =>
    onEtcd(async (directory, hosts) => {
      const { engines, registries, nodes, openNode, stop, until } = pageCluster(
        hosts,
        randomUUID(),
        DATABASE_ID,
        directory,
      )
      const files = ids.map(id => join(directory, `${id}.db`))
      const home = ids.indexOf(preferredVoter(DATABASE_ID))
      const absent = (home + 1) % ids.length
      const primary = () => engines.findIndex(engine => engine.status().health.canWrite)
      const allJoined = () => engines.every(engine => engine.status().coordinator?.inSyncNodeIds.length === 3)
      const logsEmpty = () =>
        files.every(file => numbers(file, 'SELECT count(*) AS value FROM _sirannon_changes')[0] === 0)
      const writeOrders = async (at: number, from: number, to: number) => {
        await registries[at].get(DATABASE_ID)?.watch('orders')
        for (let id = from; id <= to; id++)
          await engines[at].execute('INSERT INTO orders (id) VALUES (?)', [id], majority)
        const assigned = "SELECT seq AS value FROM sqlite_sequence WHERE name = '_sirannon_changes'"
        expect(numbers(files[at], assigned)[0]).toBeGreaterThanOrEqual(to)
      }

      try {
        await openNode(0, featureLevel, {}, RETENTION)
        await openNode(1, undefined, {}, RETENTION)
        await openNode(2, undefined, {}, RETENTION)
        await until(() => primary() === home && allJoined())
        await engines[home].execute('CREATE TABLE orders (id INTEGER PRIMARY KEY)', [], majority)
        await writeOrders(home, 1, 50)
        await until(logsEmpty)

        await nodes[home].setDraining(true)
        await until(() => primary() >= 0 && primary() !== home)
        await writeOrders(primary(), 51, 60)
        await until(logsEmpty)
        await nodes[home].setDraining(false)
        await until(() => primary() === home && allJoined())

        await stop(absent)
        await writeOrders(home, 61, 70)
        await delay(LONGER_THAN_RETENTION_MS)
        expect(numbers(files[home], 'SELECT count(*) AS value FROM _sirannon_changes')).toEqual([heldForAbsentCopy])
        await openNode(absent, undefined, {}, RETENTION)
        await until(allJoined)
        await until(logsEmpty)
        for (const file of files)
          expect(numbers(file, 'SELECT id AS value FROM orders ORDER BY id')).toEqual(
            Array.from({ length: 70 }, (_, at) => at + 1),
          )
      } finally {
        for (let i = 0; i < ids.length; i++) await stop(i)
      }
    }),
)
