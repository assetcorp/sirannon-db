import { rename } from 'node:fs/promises'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { InterceptingCall } from '@grpc/grpc-js'
import { expect, it } from 'vitest'
import type { FaultProxy } from '../e2e/lib/fault-proxy.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import {
  type EtcdRestoreRun,
  replaceEtcdWithBackup,
  saveEtcdBackup,
  startEtcdFromBackup,
  withRestorableEtcd,
} from './etcd-restore.js'
import { clusterId, ids, pageCluster } from './page-cluster.js'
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
  saveAtMajority,
  seedGroup,
  stopAll,
  UNCONFIRMED,
  unsafeReportsOf,
  writerAmong,
  writerOf,
} from './takeover-scenarios.js'

const cannotRestoreEtcd = !builtSirannonSqliteBindingPath() || !!process.env.SIRANNON_ETCD_ENDPOINT
const FIVE_VOTERS = ['store', 'harbour', 'warehouse', 'depot', 'airport']
const FORMER_PRIMARY = 2
const CONFIRMED = ['confirmed-1', 'confirmed-2', 'confirmed-3']
const SLOW_WRITE_MS = 3000

async function confirmWrites(cluster: Cluster, writer: number, confirmed: string[]) {
  for (const label of CONFIRMED) {
    await cluster.engines[writer].execute(INSERT_ITEM, [label], majority)
    confirmed.push(label)
  }
}

async function stopWriterLast(cluster: Cluster, replicas: number[], writer: number) {
  for (const i of replicas) await cluster.stop(i)
  await delay(LAPSED_SESSION_MS)
  await cluster.stop(writer)
}

async function leaveUnconfirmedWritesInLaterTerm(cluster: Cluster, groupId: string) {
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
    await drain([FORMER_PRIMARY, 0], true)
    await writerAmong(cluster, [1, 3, 4])
    await drain([FORMER_PRIMARY], false)
    await drain([1, 3, 4], true)
    await until(() => engines[FORMER_PRIMARY].status().health.canWrite)
    link.refuse(true)
    link.cut()
    for (const label of UNCONFIRMED) await engines[FORMER_PRIMARY].execute(INSERT_ITEM, [label], local)
  } finally {
    await stopAll(cluster)
    await link.close()
  }
}

async function everyVoterRefusesDuty(cluster: Cluster, reporters: number[]) {
  const reports = reporters.map(i => unsafeReportsOf(cluster, i))
  await cluster.until(() => {
    expect(writerOf(cluster, [...cluster.engines.keys()])).toBeUndefined()
    return reports.every(entries => entries.length > 0)
  })
}

async function returnToServiceBeforeRepairOf(formerPrimary: string, cluster: Cluster, groupId: string) {
  const setFormer = (flags: { faulted: boolean; repairing?: boolean }) =>
    cluster.coordinators[0].updateNodeMaintenance({ clusterId, groupId, nodeId: formerPrimary, ...flags })
  await setFormer({ faulted: true })
  await saveAtMajority(cluster, 'after')
  await setFormer({ faulted: false, repairing: true })
  await everyCopyInSync(cluster)
}

function groupOf(run: EtcdRestoreRun, voters: string[]) {
  const groupId = groupPreferring(voters[0], voters)
  const clusterOn = (hosts: string[]) =>
    pageCluster(hosts, run.keyPrefix, groupId, run.directory, undefined, undefined, voters)
  return { groupId, clusterOn }
}

async function backUpBeforeLaterTerm(
  run: EtcdRestoreRun,
  featureLevel: 6 | 7,
  afterBackup: (cluster: Cluster) => Promise<unknown> = async () => {},
): Promise<string> {
  const { groupId, clusterOn } = groupOf(run, FIVE_VOTERS)
  const cluster = clusterOn(run.etcd.endpoints)
  let backup = ''
  try {
    await seedGroup(cluster, run.directory, groupId, featureLevel, FIVE_VOTERS)
    await everyCopyInSync(cluster)
    await cluster.engines[0].execute(INSERT_ITEM, ['shared'], all)
    backup = await saveEtcdBackup(run)
    await afterBackup(cluster)
    await leaveUnconfirmedWritesInLaterTerm(cluster, groupId)
  } finally {
    await stopAll(cluster)
  }
  for (const [i, nodeId] of FIVE_VOTERS.entries())
    expect(labelsIn(run.directory, nodeId)).toEqual(i === FORMER_PRIMARY ? ['shared', ...UNCONFIRMED] : ['shared'])
  return backup
}

it.skipIf(cannotRestoreEtcd).each([
  { writer: 'the primary in a restored etcd', movesDuty: false, returns: 'before' },
  { writer: 'a voter that takes over from that primary', movesDuty: true, returns: 'before' },
  { writer: 'a voter that takes over from that primary', movesDuty: true, returns: 'after' },
])(
  'keeps the writes that $writer confirms when a primary of a later term returns with unconfirmed writes $returns the other voters report',
  ({ movesDuty, returns }) =>
    withRestorableEtcd(async run => {
      const backup = await backUpBeforeLaterTerm(run, 7)
      const { groupId, clusterOn } = groupOf(run, FIVE_VOTERS)
      const restored = clusterOn([await startEtcdFromBackup(run, backup)])
      const { coordinators, engines, openNode, stop, until } = restored
      const confirmed = ['shared']
      await delay(LAPSED_SESSION_MS)
      try {
        for (const i of [0, 1, 3, 4]) await openNode(i)
        await until(() => engines[0].status().health.canWrite)
        if (movesDuty) await stop(0)
        const writer = movesDuty ? await writerAmong(restored, [1, 3, 4]) : 0
        await confirmWrites(restored, writer, confirmed)
        const replicas = [1, 3, 4].filter(i => i !== writer)
        await stopWriterLast(restored, replicas, writer)

        const others = movesDuty ? [0, ...replicas] : replicas
        if (returns === 'after') {
          for (const i of [writer, ...others]) await openNode(i)
          await until(() => engines[writer].status().health.canWrite)
          await openNode(FORMER_PRIMARY)
          await saveAtMajority(restored, 'after')
          await everyCopyInSync(restored)
        } else {
          for (const i of [FORMER_PRIMARY, writer]) await openNode(i)
          await until(async () => {
            const state = await coordinators[writer].getReplicationGroupState(clusterId, groupId)
            return state?.repairingNodeIds.includes(FIVE_VOTERS[writer]) === true
          })
          for (const i of others) await openNode(i)
          await everyVoterRefusesDuty(restored, [FORMER_PRIMARY])
          await returnToServiceBeforeRepairOf(FIVE_VOTERS[FORMER_PRIMARY], restored, groupId)
        }
      } finally {
        await stopAll(restored)
      }
      expectConfirmedThenAfter(run.directory, confirmed, FIVE_VOTERS)
    }),
)

it.skipIf(cannotRestoreEtcd)(
  'keeps the writes that a group confirms at level 6 between an etcd restore and a second raise to level 7',
  () =>
    withRestorableEtcd(async run => {
      const { groupId, clusterOn } = groupOf(run, FIVE_VOTERS)
      const raise = { clusterId, groupId, featureLevel: 7 }
      const backup = await backUpBeforeLaterTerm(run, 6, cluster => cluster.coordinators[0].raiseFeatureLevel(raise))
      const restored = clusterOn([await startEtcdFromBackup(run, backup)])
      const { coordinators, engines, openNode, startNode, until } = restored
      const confirmed = ['shared']
      await delay(LAPSED_SESSION_MS)
      try {
        for (const i of [0, 1, 3, 4]) await openNode(i)
        await until(() => engines[0].status().health.canWrite)
        await confirmWrites(restored, 0, confirmed)
        expect((await coordinators[0].getReplicationGroupState(clusterId, groupId))?.featureLevel).toBe(6)
        await stopWriterLast(restored, [1, 3, 4], 0)

        for (const i of FIVE_VOTERS.keys()) await startNode(i)
        expect((await coordinators[0].raiseFeatureLevel(raise))?.featureLevel).toBe(7)
        await stopAll(restored)
        await delay(LAPSED_SESSION_MS)

        for (const i of [FORMER_PRIMARY, 0, 1, 3, 4]) await openNode(i)
        await saveAtMajority(restored, 'after')
        await everyCopyInSync(restored)
      } finally {
        await stopAll(restored)
      }
      expectConfirmedThenAfter(run.directory, confirmed, FIVE_VOTERS)
    }),
)

it.skipIf(cannotRestoreEtcd)(
  'keeps every confirmed write when every node stays up while an operator restores etcd to a time before primary duty moves',
  () =>
    withRestorableEtcd(async run => {
      const { directory, etcd } = run
      const { groupId, clusterOn } = groupOf(run, ids)
      const cluster = clusterOn(etcd.endpoints)
      const { coordinators, engines, until } = cluster
      const leases = () =>
        Promise.all(ids.map(async id => (await coordinators[0].getLiveNodeSession(clusterId, id))?.lease.id))
      const confirmed = ['shared']
      const link = await proxiedNode(cluster, 0)
      try {
        await seedGroup(cluster, directory, groupId, 7)
        await everyCopyInSync(cluster)
        await engines[0].execute(INSERT_ITEM, ['shared'], all)
        const leasesInBackup = await leases()
        const backup = await saveEtcdBackup(run)
        link.refuse(true)
        link.cut()
        await coordinators[0].updateNodeMaintenance({ clusterId, groupId, nodeId: ids[0], faulted: true })
        const promoted = await writerAmong(cluster, [1, 2])
        await until(() => engines[promoted].status().coordinator?.inSyncNodeIds.length === 2)
        await confirmWrites(cluster, promoted, confirmed)
        expect(labelsIn(directory, ids[0])).toEqual(['shared'])
        expect(await leases()).toEqual(leasesInBackup)

        await replaceEtcdWithBackup(run, backup)
        link.refuse(false)
        await saveAtMajority(cluster, 'after')
        await everyCopyInSync(cluster)
      } finally {
        await stopAll(cluster)
        await link.close()
      }
      expectConfirmedThenAfter(directory, confirmed)
    }),
)

it.skipIf(cannotRestoreEtcd).each([
  { backup: 'lists one voter in sync', marksRepairing: false },
  { backup: 'marks the other voters repairing', marksRepairing: true },
])('keeps every confirmed write after a restore from an etcd backup that $backup', ({ marksRepairing }) =>
  withRestorableEtcd(async run => {
    const { directory, etcd } = run
    const { groupId, clusterOn } = groupOf(run, ids)
    async function setRepairing({ coordinators }: Cluster, repairing: boolean) {
      for (const nodeId of ids.slice(1))
        await coordinators[0].updateNodeMaintenance({ clusterId, groupId, nodeId, repairing })
    }
    const cluster = clusterOn(etcd.endpoints)
    const confirmed = ['shared']
    let backup = ''
    try {
      await seedGroup(cluster, directory, groupId, 7, ids.slice(0, 1))
      if (marksRepairing) await setRepairing(cluster, true)
      backup = await saveEtcdBackup(run)
      for (const i of [1, 2]) await cluster.openNode(i)
      await everyCopyInSync(cluster)
      await cluster.engines[0].execute(INSERT_ITEM, ['shared'], all)
      await cluster.stop(0)
      await confirmWrites(cluster, await writerAmong(cluster, [1, 2]), confirmed)
    } finally {
      await stopAll(cluster)
    }

    const restored = clusterOn([await startEtcdFromBackup(run, backup)])
    await delay(LAPSED_SESSION_MS)
    try {
      for (const i of [1, 2, 0]) await restored.openNode(i)
      if (marksRepairing) {
        await everyVoterRefusesDuty(restored, [0])
        await setRepairing(restored, false)
      }
      await saveAtMajority(restored, 'after')
      await everyCopyInSync(restored)
    } finally {
      await stopAll(restored)
    }
    expectConfirmedThenAfter(directory, confirmed)
  }),
)

it.skipIf(cannotRestoreEtcd)(
  'keeps every confirmed write when an operator raises the level during a takeover in which one voter writes slowly',
  () =>
    withRestorableEtcd(async run => {
      const { directory, etcd } = run
      const { groupId, clusterOn } = groupOf(run, ids)
      const raise = { clusterId, groupId, featureLevel: 7 }
      const cluster = clusterOn(etcd.endpoints)
      const { coordinators, engines, until } = cluster
      const drainFirst = (draining: boolean) =>
        coordinators[0].updateNodeMaintenance({ clusterId, groupId, nodeId: ids[0], draining })
      const links: FaultProxy[] = []
      for (const i of ids.keys()) links.push(await proxiedNode(cluster, i))
      const confirmed = ['shared']
      let backup = ''
      let former = 0
      let successor = 0
      try {
        await seedGroup(cluster, directory, groupId, 6)
        await everyCopyInSync(cluster)
        await engines[0].execute(INSERT_ITEM, ['shared'], all)
        backup = await saveEtcdBackup(run)
        await coordinators[0].raiseFeatureLevel(raise)
        await drainFirst(true)
        former = await writerAmong(cluster, [1, 2])
        successor = 3 - former
        await until(() => engines[former].status().coordinator?.inSyncNodeIds.includes(ids[successor]) === true)
        for (const link of links) {
          link.refuse(true)
          link.cut()
        }
        for (const label of UNCONFIRMED) await engines[former].execute(INSERT_ITEM, [label], local)
        await cluster.stop(former)
        for (const link of links) link.refuse(false)
        await drainFirst(false)
        await confirmWrites(cluster, await writerAmong(cluster, [0, successor]), confirmed)
      } finally {
        await stopAll(cluster)
        for (const link of links) await link.close()
      }
      const lost = join(directory, `${ids[0]}.db`)
      await rename(lost, `${lost}.lost`)

      const restored = clusterOn([await startEtcdFromBackup(run, backup)])
      let slow = false
      restored.interceptCoordinator(
        successor,
        (options, nextCall) =>
          new InterceptingCall(nextCall(options), {
            sendMessage(message, next) {
              if (slow && options.method_definition.path.endsWith('KV/Txn'))
                setTimeout(() => next(message), SLOW_WRITE_MS)
              else next(message)
            },
          }),
      )
      await delay(LAPSED_SESSION_MS)
      try {
        for (const i of [0, 1, 2]) await restored.openNode(i)
        await restored.until(async () => {
          const state = await restored.coordinators[0].getReplicationGroupState(clusterId, groupId)
          return Object.keys(state?.historyTails ?? {}).length === 2
        })
        slow = true
        await restored.coordinators[0].raiseFeatureLevel(raise)
        await everyVoterRefusesDuty(restored, [former, successor])
        slow = false
        await returnToServiceBeforeRepairOf(ids[former], restored, groupId)
      } finally {
        slow = false
        await stopAll(restored)
      }
      expectConfirmedThenAfter(directory, confirmed)
    }),
)
