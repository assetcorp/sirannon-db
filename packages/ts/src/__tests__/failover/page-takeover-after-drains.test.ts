import { randomUUID } from 'node:crypto'
import { rename } from 'node:fs/promises'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { expect, it } from 'vitest'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { clusterId, ids, onEtcd, pageCluster } from './page-cluster.js'
import {
  all,
  everyCopyInSync,
  expectConfirmedThenAfter,
  groupPreferring,
  INSERT_ITEM,
  saveAtMajority,
  seedGroup,
  stopAll,
  writerAmong,
  writerOf,
} from './takeover-scenarios.js'

const DRAINED_HOLD_MS = 3000

it.skipIf(!builtSirannonSqliteBindingPath())(
  'gives a group a primary once the drains of its machines end, when the former primary restarts without its file',
  () =>
    onEtcd(async (directory, hosts) => {
      const groupId = groupPreferring(ids[0])
      const cluster = pageCluster(hosts, randomUUID(), groupId, directory)
      const { coordinators, engines, nodes, openNode, until } = cluster
      const group = () => coordinators[1].getReplicationGroupState(clusterId, groupId)
      try {
        await seedGroup(cluster, directory, groupId, 6)
        await everyCopyInSync(cluster)
        await engines[0].execute(INSERT_ITEM, ['shared'], all)
        for (const i of [1, 2]) await nodes[i].setDraining(true)
        await stopAll(cluster)
        const file = join(directory, `${ids[0]}.db`)
        await rename(file, `${file}.lost`)

        for (const i of [0, 1, 2]) await openNode(i)
        await until(async () => {
          const state = await group()
          return !!state?.repairingNodeIds.includes(ids[0]) && Object.keys(state.historyTails ?? {}).length === 2
        })
        await delay(DRAINED_HOLD_MS)
        expect(writerOf(cluster, [0, 1, 2])).toBeUndefined()

        for (const i of [1, 2]) await nodes[i].setDraining(false)
        await writerAmong(cluster, [1, 2])
        await saveAtMajority(cluster, 'after')
        await everyCopyInSync(cluster)
      } finally {
        await stopAll(cluster)
      }
      expectConfirmedThenAfter(directory, ['shared'])
    }),
)
