import { randomUUID } from 'node:crypto'
import { join } from 'node:path'
import { expect, it } from 'vitest'
import { readSqlite } from '../e2e/lib/served-registry.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { directoryDestination, storedBackupNames } from './directory-destination.js'
import { ids, onEtcd, pageCluster, preferredVoter } from './page-cluster.js'

const binding = builtSirannonSqliteBindingPath()
const all = { writeConcern: { level: 'all', timeoutMs: 8000 } } as const
const groupId = 'stockroom'
const depotBackups = 'backup-depot'

it.skipIf(!binding)('installs the full copy on a joining replica whose backup chain is due a new full copy', () =>
  onEtcd(async (directory, hosts) => {
    const { startNode, openNode, stop, nodes, engines, until } = pageCluster(hosts, randomUUID(), groupId, directory)
    const backups = join(directory, 'backups')
    try {
      const { registry, nodeId } = await startNode(0)
      const source = await registry.open(groupId, join(directory, `${nodeId}.db`))
      await source.execute('CREATE TABLE photos (id INTEGER PRIMARY KEY, content BLOB)')
      await source.execute('INSERT INTO photos VALUES (1, zeroblob(16777216))')
      await source.execute('CREATE TABLE inventory (id INTEGER PRIMARY KEY, stock INTEGER)')
      await source.watch('inventory')
      await source.execute('INSERT INTO inventory VALUES (1, 21)')
      await stop(0)
      await openNode(0, 6)
      await openNode(1)
      await until(
        () => engines[0].status().health.canWrite && engines[0].status().coordinator?.inSyncNodeIds.length === 2,
      )
      await openNode(2, undefined, undefined, {
        backups: {
          destination: directoryDestination(backups),
          intervalMs: 0,
          fullCopyIntervalMs: 1,
          namePrefix: depotBackups,
        },
      })
      await until(
        () =>
          engines[ids.indexOf(preferredVoter(groupId))]?.status().health.canWrite === true &&
          engines.every(
            engine => engine.status().health.canRead && engine.status().coordinator?.inSyncNodeIds.length === 3,
          ),
      )
      const primary = engines.find(engine => engine.status().health.canWrite)
      if (!primary) throw new Error('The group has no primary')
      await primary.execute('UPDATE inventory SET stock = 17 WHERE id = 1', undefined, all)

      expect(readSqlite(join(directory, `${ids[2]}.db`), 'SELECT stock FROM inventory')).toEqual([{ stock: 17n }])
      const depotCopies = (await storedBackupNames(backups)).filter(name => name.startsWith(depotBackups))
      expect(depotCopies.length).toBeGreaterThanOrEqual(2)
    } finally {
      await Promise.allSettled(nodes.map((_, i) => stop(i)))
    }
  }),
)
