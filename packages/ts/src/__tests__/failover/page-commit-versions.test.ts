import { expect, it } from 'vitest'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { clusterId, onEtcd } from './page-cluster.js'
import {
  type Cluster,
  everyCopyInSync,
  expectConfirmedThenAfter,
  INSERT_ITEM,
  majority,
  returnFormerPrimary,
  saveAtMajority,
  stopAll,
  UNCONFIRMED,
} from './takeover-scenarios.js'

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
      .then(state => expect(state?.featureLevel).toBe(7))
      .then(() =>
        until(async () => (await coordinators[1].getReplicationGroupState(clusterId, groupId))?.featureLevel === 7),
      )
      .finally(() => {
        raised = true
      }),
  ])
  return confirmed
}

it.skipIf(!builtSirannonSqliteBindingPath())(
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
