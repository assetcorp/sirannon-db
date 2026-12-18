import { readFileSync } from 'node:fs'
import { pageCluster } from './page-cluster.js'

const [directory, keyPrefix, groupId, ...hosts] = process.argv.slice(2)
const { engines, openNode, stop, until } = pageCluster(hosts, keyPrefix, groupId, directory, readFileSync(0))
await openNode(0)
await openNode(1)
await openNode(2)
await until(
  () =>
    engines[0].status().health.canWrite &&
    engines.every(engine => engine.status().coordinator?.inSyncNodeIds.length === 3),
)
await stop(2)
await engines[0].execute('UPDATE inventory SET stock = stock + 1 WHERE id = 1', undefined, {
  writeConcern: { level: 'majority', timeoutMs: 8000 },
})
process.kill(process.pid, 'SIGKILL')
