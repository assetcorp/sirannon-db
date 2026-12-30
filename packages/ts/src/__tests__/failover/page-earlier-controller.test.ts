import { spawn } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { join } from 'node:path'
import { betterSqlite3 } from 'sirannon-db-before-commit-versions/driver/better-sqlite3'
import { ReplicationNode } from 'sirannon-db-before-commit-versions/replication'
import { createEtcdCoordinator } from 'sirannon-db-before-commit-versions/replication/coordinator/etcd'
import { expect, it } from 'vitest'
import { betterSqlite3 as currentBetterSqlite3 } from '../../drivers/better-sqlite3/index.js'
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

const LOCK_HOLDER = `
const { DatabaseSync } = require('node:sqlite')
const files = process.argv.slice(1).map(path => new DatabaseSync(path, { timeout: 5000 }))
for (const file of files) file.exec('BEGIN IMMEDIATE')
process.stdout.write('locked')
process.stdin.resume().on('end', () => process.exit())
`

async function lockAgainstWrites(paths: string[]) {
  const holder = spawn(process.execPath, ['--no-warnings', '-e', LOCK_HOLDER, ...paths], {
    stdio: ['pipe', 'pipe', 'inherit'],
  })
  const exited = once(holder, 'exit')
  const early = exited.then(() => {
    throw new Error('The process that locks the files exited early')
  })
  await Promise.race([once(holder.stdout, 'data'), early])
  return async () => {
    holder.stdin.end()
    await exited
  }
}

function firstCommitFailsAfterTheFloorReturns({ errors, until }: Cluster, oracle: EtcdOracle, group: string) {
  return until(async () => {
    const record = await oracle.groupRecord(group)
    const primary = (await oracle.group())?.currentPrimary?.nodeId
    const refused = [...errors].some(error => error.startsWith(`${primary} page-replication database is locked`))
    return refused && Number(record?.commitVersionFloor) > 0
  })
}

it.skipIf(!builtSirannonSqliteBindingPath()).each([
  { writes: 'confirms writes', confirmsAfterLoss: true, failsFirstCommit: false },
  { writes: 'confirms no write', confirmsAfterLoss: false, failsFirstCommit: false },
  { writes: 'confirms no write after its first commit fails', confirmsAfterLoss: false, failsFirstCommit: true },
])(
  'elects the voter that a controller of version 0.5.8 promotes, which $writes, when every voter restarts beside the former primary',
  ({ confirmsAfterLoss, failsFirstCommit }) =>
    onEtcd(async (directory, hosts) => {
      const keyPrefix = randomUUID()
      const earlier = earlierNode(hosts, keyPrefix)
      const sqliteBindingPath = builtSirannonSqliteBindingPath() ?? undefined
      let firstCommitFailed: Promise<void> | undefined
      try {
        const { cluster, groupId, link, promoted, confirmed } = await returnFormerPrimary(directory, hosts, {
          startsSecondTerm: false,
          unconfirmed: UNCONFIRMED,
          featureLevel: 7,
          keyPrefix,
          driver: failsFirstCommit
            ? currentBetterSqlite3({ rowCounts: true, sqliteBindingPath, busyTimeout: 20 })
            : undefined,
          confirmsAfterLoss,
          async beforeLoss(started, group) {
            const oracle = new EtcdOracle(hosts, keyPrefix, clusterId, group)
            await earlier.node.start()
            await holdsControllerLease(started, oracle)
            expect(await oracle.groupRecord(group)).toMatchObject({ featureLevel: 7, commitVersionFloor: '0' })
            if (!failsFirstCommit) return []
            const unlock = await lockAgainstWrites(ids.slice(1).map(nodeId => join(directory, `${nodeId}.db`)))
            firstCommitFailed = firstCommitFailsAfterTheFloorReturns(started, oracle, group).finally(unlock)
            firstCommitFailed.catch(() => undefined)
            return []
          },
        })
        try {
          await firstCommitFailed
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
        await Promise.allSettled([firstCommitFailed])
        await earlier.stop()
      }
    }),
)
