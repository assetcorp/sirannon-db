import { randomUUID } from 'node:crypto'
import { betterSqlite3 } from 'sirannon-db-before-commit-versions/driver/better-sqlite3'
import { ReplicationNode } from 'sirannon-db-before-commit-versions/replication'
import { createEtcdCoordinator } from 'sirannon-db-before-commit-versions/replication/coordinator/etcd'
import { expect, it } from 'vitest'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { EtcdOracle } from './etcd-oracle.js'
import { clusterId, ids, onEtcd } from './page-cluster.js'
import {
  type Cluster,
  everyCopyInSync,
  expectConfirmedThenAfter,
  returnFormerPrimary,
  saveAtMajority,
  stopAll,
  UNCONFIRMED,
} from './takeover-scenarios.js'

const EARLIER_NODE = 'harbour'

function earlierNode(hosts: string[], keyPrefix: string) {
  const coordinator = createEtcdCoordinator({ hosts, keyPrefix, allowInsecure: true })
  const node = new ReplicationNode({
    nodeId: EARLIER_NODE,
    clusterId,
    coordinator,
    driver: betterSqlite3({ rowCounts: true, sqliteBindingPath: builtSirannonSqliteBindingPath() ?? undefined }),
    transport: { host: '127.0.0.1', insecure: true },
    controller: { tickIntervalMs: 10 },
    sessionTtlMs: 3500,
  })
  async function stop() {
    await node.stop()
    await coordinator.close()
  }
  return { node, stop }
}

async function holdsControllerLease({ coordinators, until }: Cluster, oracle: EtcdOracle) {
  await until(async () => {
    const controller = await oracle.controller()
    if (controller?.holderId.includes(EARLIER_NODE)) return true
    if (controller) for (const coordinator of coordinators) await coordinator.releaseLease(controller.leaseId)
    return false
  })
}

it.skipIf(!builtSirannonSqliteBindingPath()).each([
  { writes: 'confirms writes', confirmsAfterLoss: true },
  { writes: 'confirms no write', confirmsAfterLoss: false },
])(
  'elects the voter that a controller of version 0.5.8 promotes, which $writes, when every voter restarts beside the former primary',
  ({ confirmsAfterLoss }) =>
    onEtcd(async (directory, hosts) => {
      const keyPrefix = randomUUID()
      const earlier = earlierNode(hosts, keyPrefix)
      try {
        const { cluster, groupId, link, promoted, confirmed } = await returnFormerPrimary(directory, hosts, {
          startsSecondTerm: false,
          unconfirmed: UNCONFIRMED,
          featureLevel: 7,
          keyPrefix,
          confirmsAfterLoss,
          async beforeLoss(started, group) {
            const oracle = new EtcdOracle(hosts, keyPrefix, clusterId, group)
            await earlier.node.start()
            await holdsControllerLease(started, oracle)
            expect(await oracle.groupRecord(group)).toMatchObject({ featureLevel: 7, commitVersionFloor: '0' })
            return []
          },
        })
        try {
          await saveAtMajority(cluster, 'after')
          await everyCopyInSync(cluster)
          const oracle = new EtcdOracle(hosts, keyPrefix, clusterId, groupId)
          const record = await oracle.groupRecord(groupId)
          expect(Number(record?.commitVersionFloor)).toBeGreaterThan(0)
          const primaries = (await oracle.primaryHistory()).map(({ nodeId }) => nodeId)
          expect(primaries.slice(0, 3)).toEqual([ids[0], ids[promoted], ids[promoted]])
        } finally {
          await stopAll(cluster)
          await link.close()
        }
        expectConfirmedThenAfter(directory, confirmed)
      } finally {
        await earlier.stop()
      }
    }),
)
