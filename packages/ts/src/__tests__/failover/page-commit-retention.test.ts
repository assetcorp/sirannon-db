import { randomUUID } from 'node:crypto'
import { readFile } from 'node:fs/promises'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { expect, it } from 'vitest'
import { DATABASE_ID } from '../e2e/device-sync-server/harness.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { ids, onEtcd, pageCluster } from './page-cluster.js'

const binding = builtSirannonSqliteBindingPath()
const all = { writeConcern: { level: 'all', timeoutMs: 8000 } } as const
const ORDERS = 2_600
const COMMITS_BETWEEN_TRIMS = 1_000
const NEWEST_COMMITS_AND_MEMBER_POSITIONS = 100

interface FileHistory {
  commits: number
  orders: number
  receiptHeld: boolean
}

async function readHistory(path: string): Promise<FileHistory> {
  const receipt = JSON.parse(await readFile(`${path}.pages-local`, 'utf8')) as { commitId: string }
  const connection = new DatabaseSync(path, { readOnly: true })
  try {
    const commits = connection.prepare('SELECT count(*) AS total FROM _sirannon_page_commits').get() as {
      total: number
    }
    const orders = connection.prepare('SELECT count(*) AS total FROM orders').get() as { total: number }
    const receiptRow = connection
      .prepare('SELECT count(*) AS total FROM _sirannon_page_commits WHERE lower(hex(id)) = ?')
      .get(receipt.commitId) as { total: number }
    return { commits: commits.total, orders: orders.total, receiptHeld: receiptRow.total === 1 }
  } finally {
    connection.close()
  }
}

it.skipIf(!binding)(
  'keeps the page history of every file bounded while the group commits thousands of writes, and a replica still rejoins after a restart',
  () =>
    onEtcd(async (directory, hosts) => {
      const { engines, openNode, stop, until } = pageCluster(hosts, randomUUID(), DATABASE_ID, directory)
      const files = ids.map(id => join(directory, `${id}.db`))
      const settled = () =>
        engines[0]?.status().health.canWrite &&
        engines.every(e => e.status().health.canRead && e.status().coordinator?.inSyncNodeIds.length === 3)
      try {
        await openNode(0, 6)
        await openNode(1)
        await openNode(2)
        await until(settled)
        await engines[0].execute('CREATE TABLE orders (id INTEGER PRIMARY KEY, quantity INTEGER NOT NULL)', [], all)
        for (let id = 1; id <= ORDERS; id++)
          await engines[0].execute('INSERT INTO orders (id, quantity) VALUES (?, ?)', [id, id % 7], all)

        let histories: FileHistory[] = []
        await until(async () => {
          histories = await Promise.all(files.map(readHistory))
          return histories.every(
            history =>
              history.orders === ORDERS &&
              history.commits <= COMMITS_BETWEEN_TRIMS + NEWEST_COMMITS_AND_MEMBER_POSITIONS &&
              history.commits === histories[0].commits,
          )
        })
        for (const history of histories) {
          expect(history.orders).toBe(ORDERS)
          expect(history.commits).toBeLessThanOrEqual(COMMITS_BETWEEN_TRIMS + NEWEST_COMMITS_AND_MEMBER_POSITIONS)
          expect(history.receiptHeld).toBe(true)
        }

        await engines[2].stop()
        await engines[2].start()
        await until(settled)
        await engines[0].execute('INSERT INTO orders (id, quantity) VALUES (?, ?)', [ORDERS + 1, 3], all)
        const after = await Promise.all(files.map(readHistory))
        expect(after.map(history => history.orders)).toEqual([ORDERS + 1, ORDERS + 1, ORDERS + 1])
      } finally {
        for (let i = 0; i < ids.length; i++) await stop(i)
      }
    }),
)
