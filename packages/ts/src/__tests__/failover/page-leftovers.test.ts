import { randomBytes, randomUUID } from 'node:crypto'
import { readdir, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { expect, it } from 'vitest'
import { DATABASE_ID } from '../e2e/device-sync-server/harness.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { ids, onEtcd, pageCluster } from './page-cluster.js'

const binding = builtSirannonSqliteBindingPath()
const all = { writeConcern: { level: 'all', timeoutMs: 8000 } } as const

function leftoversBeside(file: string) {
  const live = randomUUID()
  const saved = randomBytes(16).toString('hex')
  return [
    `${file}.pages-incoming-${randomUUID()}`,
    `${file}.pages-incoming-${live}.part`,
    `${file}.pages-incoming-${live}-wal`,
    `${file}.upgrade-${live}`,
    `${file}.upgrade-${live}-wal`,
    `${file}.upgrade-${live}-shm`,
    `${file}.pages-${live}`,
    `${file}.pages-${live}.${randomUUID()}`,
    `${file}.pages-${saved}`,
    `${file}.pages-${saved}.json`,
    `${file}.pages-${saved}.${randomUUID()}`,
    `${file}.pages-copy-${randomUUID()}`,
    `${file}.pages-local.${randomUUID()}`,
  ]
}

function unrelatedBeside(file: string) {
  return [
    `${file}.pages-notes.txt`,
    `${file}.upgrade-plan`,
    `${file}.pages-local.bak`,
    `archive-${file}.pages-incoming-${randomUUID()}`,
  ]
}

function readStock(path: string) {
  const connection = new DatabaseSync(path, { readOnly: true })
  try {
    return connection.prepare('SELECT sku, quantity FROM stock ORDER BY sku').all()
  } finally {
    connection.close()
  }
}

it.skipIf(!binding)(
  'removes the files that a crash or an aborted upgrade left beside each database when its node starts, and keeps every other file',
  () =>
    onEtcd(async (directory, hosts) => {
      const { engines, openNode, stop, until } = pageCluster(hosts, randomUUID(), DATABASE_ID, directory)
      const files = ids.map(id => `${id}.db`)
      const leftovers = files.flatMap(leftoversBeside)
      const unrelated = files.flatMap(unrelatedBeside)
      for (const name of [...leftovers, ...unrelated]) await writeFile(join(directory, name), randomBytes(64))
      try {
        await openNode(0, 6)
        await openNode(1)
        await openNode(2)
        await until(() =>
          engines.every(e => e.status().health.canRead && e.status().coordinator?.inSyncNodeIds.length === 3),
        )
        await engines[0].execute('CREATE TABLE stock (sku TEXT PRIMARY KEY, quantity INTEGER NOT NULL)', [], all)
        await engines[0].execute("INSERT INTO stock VALUES ('anchor-bolt', 40)", [], all)

        const remaining = new Set(await readdir(directory))
        expect(leftovers.filter(name => remaining.has(name))).toEqual([])
        expect(unrelated.filter(name => !remaining.has(name))).toEqual([])
        for (const file of files) {
          expect(remaining.has(file)).toBe(true)
          expect(remaining.has(`${file}.pages-local`)).toBe(true)
          expect(readStock(join(directory, file))).toEqual([{ sku: 'anchor-bolt', quantity: 40 }])
        }
        const pageFiles = [...remaining].filter(name => /\.(?:pages|upgrade)-/.test(name))
        expect(pageFiles.sort()).toEqual(
          [
            ...unrelated.filter(name => /\.(?:pages|upgrade)-/.test(name)),
            ...files.map(file => `${file}.pages-local`),
          ].sort(),
        )
      } finally {
        for (let i = 0; i < ids.length; i++) await stop(i)
      }
    }),
)
