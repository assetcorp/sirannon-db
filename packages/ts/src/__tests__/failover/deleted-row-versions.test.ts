import { randomBytes, randomUUID } from 'node:crypto'
import net from 'node:net'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import BetterSqlite3 from 'better-sqlite3'
import { expect, it } from 'vitest'
import { Sirannon } from '../../core/sirannon.js'
import type { SirannonServer } from '../../server/server.js'
import {
  DATABASE_ID,
  DEVICE,
  deviceChange,
  NOTES_DDL,
  push,
  storedNotes,
  wireBatch,
} from '../e2e/device-sync-server/harness.js'
import { encodeHlc } from '../e2e/lib/device-sync-oracle.js'
import { startFaultProxy } from '../e2e/lib/fault-proxy.js'
import { listenOnLoopback } from '../e2e/lib/listening-server.js'
import { loopbackEndpoint } from '../e2e/lib/loopback.js'
import { closeListener, listenOnLoopback as openListener } from '../e2e/lib/tcp-relay.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { clusterId, ids, onEtcd, pageCluster, preferredVoter } from './page-cluster.js'

const binding = builtSirannonSqliteBindingPath()
const majority = { writeConcern: { level: 'majority', timeoutMs: 8000 } } as const
const RETENTION = { cdcRetention: 400, cdcPollInterval: 5 }
const LONGER_THAN_RETENTION_MS = 1_500
const NOTES = 600
const DELETED_NOTES = 500

async function freePort(): Promise<number> {
  const listener = net.createServer()
  const port = await openListener(listener)
  await closeListener(listener)
  return port
}

function query<T>(path: string, sql: string): T[] {
  const connection = new BetterSqlite3(path, { readonly: true, nativeBinding: binding ?? undefined })
  try {
    return connection.prepare<[], T>(sql).all()
  } finally {
    connection.close()
  }
}

function versionedColumns(path: string, table = 'notes'): Map<string, string> {
  const rows = query<{ row_id: string; column_name: string }>(
    path,
    `SELECT row_id, column_name FROM _sirannon_column_versions
     WHERE table_name = '${table}' ORDER BY row_id, column_name`,
  )
  const columns = new Map<string, string>()
  for (const row of rows) {
    const known = columns.get(row.row_id)
    columns.set(row.row_id, known === undefined ? row.column_name : `${known},${row.column_name}`)
  }
  return columns
}

function logIsEmpty(path: string): boolean {
  return query<{ n: number }>(path, 'SELECT count(*) AS n FROM _sirannon_changes')[0]?.n === 0
}

it.skipIf(!binding).each([{ featureLevel: 5 }, { featureLevel: 6 }, { featureLevel: 7 }] as const)(
  'keeps one entry for each deleted row on every copy at feature level $featureLevel, and refuses an older device change after a promotion',
  ({ featureLevel }) =>
    onEtcd(async (directory, hosts) => {
      const { coordinators, engines, registries, openNode, stop, until } = pageCluster(
        hosts,
        randomUUID(),
        DATABASE_ID,
        directory,
      )
      const files = ids.map(id => join(directory, `${id}.db`))
      const primary = () => engines.findIndex(engine => engine.status().health.canWrite)
      let server: SirannonServer<{ userId: string }> | undefined
      const acceptDevices = async (node: number) => {
        await server?.close()
        server = await listenOnLoopback(registries[node], {
          acceptDeviceSync: true,
          authenticate: () => ({ userId: 'u_amara' }),
        })
        return `http://127.0.0.1:${server.listeningPort}`
      }
      try {
        await openNode(0, featureLevel, {}, RETENTION)
        await openNode(1, undefined, {}, RETENTION)
        await openNode(2, undefined, {}, RETENTION)
        const allJoined = () => engines.every(engine => engine.status().coordinator?.inSyncNodeIds.length === 3)
        await until(() => primary() >= 0 && allJoined())
        const home = primary()
        await acceptDevices(home)
        await engines[home].execute(NOTES_DDL, [], majority)
        await engines[home].execute(
          `WITH RECURSIVE ids(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM ids WHERE id < ${NOTES})
           INSERT INTO notes SELECT id, 'note ' || id FROM ids`,
          [],
          majority,
        )
        await engines[home].execute('CREATE TABLE drafts (id INTEGER PRIMARY KEY, body TEXT)', [], majority)
        await engines[home].execute("INSERT INTO drafts VALUES (1, 'one'), (2, 'two')", [], majority)
        await delay(20)
        const beforeDeletes = encodeHlc(Date.now(), 0, DEVICE)
        await delay(20)
        await engines[home].execute('DELETE FROM notes WHERE id <= ?', [DELETED_NOTES], majority)
        await engines[home].execute('DELETE FROM drafts WHERE id = 1', [], majority)
        await engines[home].execute('ALTER TABLE drafts RENAME TO memos', [], majority)
        await until(() => files.every(logIsEmpty))
        for (const file of files) {
          expect(versionedColumns(file, 'memos')).toEqual(
            new Map([
              ['1', ''],
              ['2', 'body,id'],
            ]),
          )
          expect(versionedColumns(file, 'drafts')).toEqual(new Map())
        }

        const expected = new Map<string, string>()
        for (let id = 1; id <= NOTES; id++) expected.set(String(id), id <= DELETED_NOTES ? '' : 'body,id')
        for (const file of files) expect(versionedColumns(file)).toEqual(expected)

        await stop(home)
        await until(() => primary() >= 0 && primary() !== home)
        const next = primary()
        const pushed = await push(
          await acceptDevices(next),
          wireBatch([
            deviceChange({ id: 1, hlc: beforeDeletes, txId: 'tx-old-insert' }),
            deviceChange({ id: NOTES, operation: 'update', hlc: encodeHlc(1, 0, DEVICE), txId: 'tx-old-update' }),
          ]),
        )
        expect([pushed.status, pushed.body]).toEqual([200, { applied: 0, skipped: 2, conflicts: 1 }])
        await engines[next].execute("INSERT INTO notes VALUES (2, 'note 2 again')", [], majority)

        await openNode(home, undefined, {}, RETENTION)
        await until(allJoined)
        const notes = [
          { id: 2, body: 'note 2 again' },
          ...Array.from({ length: NOTES - DELETED_NOTES }, (_, at) => ({
            id: DELETED_NOTES + at + 1,
            body: `note ${DELETED_NOTES + at + 1}`,
          })),
        ]
        await until(() => files.every(file => JSON.stringify(storedNotes(file)) === JSON.stringify(notes)))

        if (featureLevel !== 6) return
        const recorded = 'SELECT * FROM _sirannon_column_versions ORDER BY table_name, row_id, column_name'
        const versions = query<{ table_name: string }>(files[home], recorded)
        await coordinators[home].raiseFeatureLevel({ clusterId, groupId: DATABASE_ID, featureLevel: 7 })
        const layout = "SELECT type, name FROM sqlite_schema WHERE name LIKE '%column_versions' AND type != 'index'"
        const converted = [{ type: 'view', name: '_sirannon_column_versions' }]
        for (let write = 0; !files.every(file => JSON.stringify(query(file, layout)) === JSON.stringify(converted)); ) {
          await engines[primary()].execute('UPDATE memos SET body = ? WHERE id = 2', [`two ${write++}`], majority)
          if (write > 5_000) throw new Error('The group kept the layout of the earlier release')
        }
        for (const file of files) {
          const kept = query<{ table_name: string }>(file, recorded).filter(entry => entry.table_name === 'notes')
          expect(kept).toEqual(versions.filter(entry => entry.table_name === 'notes'))
        }
      } finally {
        await server?.close()
        for (let i = 0; i < ids.length; i++) await stop(i)
      }
    }),
)

it.skipIf(!binding)('frees the versions of deleted rows with binary keys, and renames a table that was rebuilt', () =>
  onEtcd(async (directory, hosts) => {
    const { engines, registries, openNode, stop, until } = pageCluster(hosts, randomUUID(), DATABASE_ID, directory)
    const files = ids.map(id => join(directory, `${id}.db`))
    const primary = () => engines.findIndex(engine => engine.status().health.canWrite)
    try {
      await openNode(0, 6, {}, RETENTION)
      await openNode(1, undefined, {}, RETENTION)
      await openNode(2, undefined, {}, RETENTION)
      await until(
        () => primary() >= 0 && engines.every(engine => engine.status().coordinator?.inSyncNodeIds.length === 3),
      )
      const engine = engines[primary()]
      await engine.execute('CREATE TABLE orders (id BLOB PRIMARY KEY, item TEXT)', [], majority)
      await engine.transaction(async tx => {
        for (let order = 0; order < 40; order++) {
          await tx.execute('INSERT INTO orders VALUES (?, ?)', [randomBytes(16), `item ${order}`])
        }
      }, majority)
      await engine.execute("DELETE FROM orders WHERE item <> 'item 0'", [], majority)
      await until(() => files.every(logIsEmpty))

      for (const file of files) {
        const columns = [...versionedColumns(file, 'orders').values()]
        expect(columns.filter(recorded => recorded !== '')).toEqual(['id,item'])
        expect(columns.length).toBeGreaterThanOrEqual(40)
      }

      await registries[primary()].get(DATABASE_ID)?.migrate([
        {
          version: 1,
          name: 'number_orders',
          up: `CREATE TABLE orders_rebuilt (id INTEGER PRIMARY KEY, item TEXT);
               INSERT INTO orders_rebuilt SELECT 1, item FROM orders;
               DROP TABLE orders;
               ALTER TABLE orders_rebuilt RENAME TO orders`,
        },
      ])
      await engine.execute("INSERT INTO orders VALUES (2, 'item 2')", [], majority)
      await engine.execute('DELETE FROM orders WHERE id = 2', [], majority)
      await engine.execute('ALTER TABLE orders RENAME TO orders_rebuilt', [], majority)
      await until(() => files.every(logIsEmpty))
      for (const file of files) {
        expect(query(file, 'SELECT id, item FROM orders_rebuilt')).toEqual([{ id: 1, item: 'item 0' }])
        expect(versionedColumns(file, 'orders')).toEqual(new Map())
        expect(versionedColumns(file, 'orders_rebuilt')).toEqual(
          new Map([
            ['1', 'id,item'],
            ['2', ''],
          ]),
        )
      }
    } finally {
      for (let i = 0; i < ids.length; i++) await stop(i)
    }
  }),
)

it.skipIf(!binding)(
  'restores a row with its versions when a former primary compacts a delete that no replica received',
  () =>
    onEtcd(async (directory, hosts) => {
      const { drivers, engines, openNode, stop, until, route } = pageCluster(
        hosts,
        randomUUID(),
        DATABASE_ID,
        directory,
      )
      const files = ids.map(id => join(directory, `${id}.db`))
      const primary = () => engines.findIndex(engine => engine.status().health.canWrite)
      const home = ids.indexOf(preferredVoter(DATABASE_ID))
      const port = await freePort()
      const link = await startFaultProxy(port)
      route(home, port, loopbackEndpoint(link.port))
      try {
        for (const [i] of ids.entries()) await openNode(i, i === 0 ? 5 : undefined, {}, RETENTION)
        const allJoined = () => engines.every(engine => engine.status().coordinator?.inSyncNodeIds.length === 3)
        await until(() => primary() === home && allJoined())
        await engines[home].execute(NOTES_DDL, [], majority)
        await engines[home].execute("INSERT INTO notes VALUES (1, 'one'), (2, 'two')", [], majority)
        await until(() => files.every(logIsEmpty))

        link.refuse(true)
        link.cut()
        await engines[home].execute('DELETE FROM notes WHERE id = 1', [], { writeConcern: { level: 'local' } })
        expect(storedNotes(files[home])).toEqual([{ id: 2, body: 'two' }])
        await delay(LONGER_THAN_RETENTION_MS)
        await stop(home)
        const offline = new Sirannon({ driver: drivers[home] })
        const db = await offline.open(DATABASE_ID, files[home], { ...RETENTION, replicated: true })
        await db.compact()
        await offline.shutdown()
        expect(versionedColumns(files[home]).get('1')).toBe(',body,id')

        await until(() => primary() >= 0 && primary() !== home)
        await engines[primary()].execute("INSERT INTO notes VALUES (3, 'three')", [], majority)
        link.refuse(false)
        await openNode(home, undefined, {}, RETENTION)
        await until(allJoined)
        const notes = [
          { id: 1, body: 'one' },
          { id: 2, body: 'two' },
          { id: 3, body: 'three' },
        ]
        await until(() => files.every(file => JSON.stringify(storedNotes(file)) === JSON.stringify(notes)))
        for (const file of files) expect(versionedColumns(file).get('1')).toBe('body,id')
      } finally {
        for (let i = 0; i < ids.length; i++) await stop(i)
        await link.close()
      }
    }),
)
