import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { expect, it } from 'vitest'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { cleanupRunResources, failoverRunPrefix, startEtcdCluster } from './docker.js'
import { saveEtcdBackup, startEtcdFromBackup } from './etcd-restore.js'
import { clusterId, onEtcd, pageCluster } from './page-cluster.js'
import {
  all,
  type Cluster,
  everyCopyInSync,
  expectConfirmedThenAfter,
  groupPreferring,
  INSERT_ITEM,
  LAPSED_SESSION_MS,
  labelsIn,
  local,
  majority,
  proxiedNode,
  returnFormerPrimary,
  saveAtMajority,
  seedGroup,
  stopAll,
  UNCONFIRMED,
  unsafeReportsOf,
  writerAmong,
  writerOf,
} from './takeover-scenarios.js'

const binding = builtSirannonSqliteBindingPath()
const externalEtcd = process.env.SIRANNON_ETCD_ENDPOINT
const FIVE_VOTERS = ['warehouse', 'store', 'depot', 'harbour', 'airport']
const FORMER_PRIMARY = 2
const FORMER_PRIMARY_PROMOTIONS = 3

async function writeWhileTheGroupChangesLevel(cluster: Cluster, groupId: string): Promise<string[]> {
  const { coordinators, engines, until } = cluster
  const confirmed: string[] = []
  let raised = false
  async function write() {
    for (let i = 1; !raised || i <= 20; i++) {
      const label = `during-the-raise-${i}`
      await engines[0].execute(INSERT_ITEM, [label], majority)
      confirmed.push(label)
    }
  }
  const writes = write()
  await Promise.all([
    writes,
    coordinators[0]
      .raiseFeatureLevel({ clusterId, groupId, featureLevel: 7 })
      .then(() =>
        until(async () => (await coordinators[1].getReplicationGroupState(clusterId, groupId))?.featureLevel === 7),
      )
      .finally(() => {
        raised = true
      }),
  ])
  return confirmed
}

it.skipIf(!binding)(
  'keeps every confirmed write when an operator raises the feature level during writes and the primary then stops',
  () =>
    onEtcd(async (directory, hosts) => {
      const { cluster, link, confirmed } = await returnFormerPrimary(directory, hosts, {
        startsSecondTerm: false,
        unconfirmed: UNCONFIRMED,
        beforeLoss: writeWhileTheGroupChangesLevel,
      })
      try {
        await saveAtMajority(cluster, 'after')
        await everyCopyInSync(cluster)
      } finally {
        await stopAll(cluster)
        await link.close()
      }
      expectConfirmedThenAfter(directory, confirmed)
    }),
)

async function leaveUnconfirmedWritesInLaterTerm(cluster: Cluster, groupId: string): Promise<bigint> {
  const { coordinators, engines, until } = cluster
  const link = await proxiedNode(cluster, FORMER_PRIMARY)
  async function drain(nodes: number[], draining: boolean) {
    for (const i of nodes)
      await coordinators[0].updateNodeMaintenance({ clusterId, groupId, nodeId: FIVE_VOTERS[i], draining })
  }
  try {
    await cluster.stop(FORMER_PRIMARY)
    await cluster.openNode(FORMER_PRIMARY)
    await everyCopyInSync(cluster)
    for (let promotions = 0; promotions < FORMER_PRIMARY_PROMOTIONS; promotions++) {
      await drain([1, 3, 4], false)
      await drain([FORMER_PRIMARY, 0], true)
      await writerAmong(cluster, [1, 3, 4])
      await until(() => !engines[FORMER_PRIMARY].status().health.canWrite)
      await drain([FORMER_PRIMARY], false)
      await drain([1, 3, 4], true)
      await until(() => engines[FORMER_PRIMARY].status().health.canWrite)
    }
    const term = engines[FORMER_PRIMARY].status().coordinator?.primaryTerm
    if (term === undefined) throw new Error('The former primary has no term')
    link.refuse(true)
    link.cut()
    for (const label of UNCONFIRMED) await engines[FORMER_PRIMARY].execute(INSERT_ITEM, [label], local)
    return term
  } finally {
    await stopAll(cluster)
    await link.close()
  }
}

it.skipIf(!binding || externalEtcd)(
  'keeps a former primary from a later term out of duty when a restored etcd confirms writes in an earlier term',
  async () => {
    const directory = await mkdtemp(join(tmpdir(), 'page-commit-terms-'))
    const prefix = failoverRunPrefix()
    const keyPrefix = randomUUID()
    const groupId = groupPreferring(FIVE_VOTERS[0], FIVE_VOTERS)
    const fiveNodes = (hosts: string[]) =>
      pageCluster(hosts, keyPrefix, groupId, directory, undefined, undefined, FIVE_VOTERS)
    try {
      const etcd = await startEtcdCluster(prefix)
      const cluster = fiveNodes(etcd.endpoints)
      let backup = ''
      let laterTerm = 0n
      try {
        await seedGroup(cluster, directory, groupId, 7, FIVE_VOTERS)
        await everyCopyInSync(cluster)
        await cluster.engines[0].execute(INSERT_ITEM, ['shared'], all)
        backup = await saveEtcdBackup(etcd, directory)
        laterTerm = await leaveUnconfirmedWritesInLaterTerm(cluster, groupId)
      } finally {
        await stopAll(cluster)
      }
      expect(labelsIn(directory, FIVE_VOTERS[FORMER_PRIMARY])).toEqual(['shared', ...UNCONFIRMED])
      for (const i of [0, 1, 3, 4]) expect(labelsIn(directory, FIVE_VOTERS[i])).toEqual(['shared'])

      const restored = fiveNodes([await startEtcdFromBackup(prefix, backup)])
      const { coordinators, engines, openNode, stop, until } = restored
      const confirmed = ['shared']
      await delay(LAPSED_SESSION_MS)
      try {
        for (const i of [0, 1, 3, 4]) await openNode(i)
        await until(() => engines[0].status().health.canWrite)
        await stop(0)
        const promoted = await writerAmong(restored, [1, 3, 4])
        expect(engines[promoted].status().coordinator?.primaryTerm).toBeLessThan(laterTerm)
        for (const label of ['confirmed-1', 'confirmed-2', 'confirmed-3']) {
          await engines[promoted].execute(INSERT_ITEM, [label], majority)
          confirmed.push(label)
        }
        const others = [1, 3, 4].filter(i => i !== promoted)
        for (const i of others) await stop(i)
        await delay(LAPSED_SESSION_MS)
        await stop(promoted)

        await openNode(FORMER_PRIMARY)
        await openNode(promoted)
        await until(async () => {
          const state = await coordinators[promoted].getReplicationGroupState(clusterId, groupId)
          return !!state?.repairingNodeIds.includes(FIVE_VOTERS[promoted])
        })
        const candidates = [FORMER_PRIMARY, 0, ...others]
        for (const i of [0, ...others]) await openNode(i)
        const reports = candidates.map(i => unsafeReportsOf(restored, i))
        await until(() => {
          expect(writerOf(restored, candidates)).toBeUndefined()
          return reports.every(entries => entries.length > 0)
        })

        await coordinators[0].updateNodeMaintenance({
          clusterId,
          groupId,
          nodeId: FIVE_VOTERS[FORMER_PRIMARY],
          repairing: true,
        })
        await saveAtMajority(restored, 'after')
        await everyCopyInSync(restored)
      } finally {
        await stopAll(restored)
      }
      expectConfirmedThenAfter(directory, confirmed, FIVE_VOTERS)
    } finally {
      await cleanupRunResources(prefix)
      await rm(directory, { force: true, recursive: true })
    }
  },
)
