import { expect, it } from 'vitest'
import { InMemoryClusterCoordinator } from '../../../replication/coordinator/in-memory.js'
import type { ClusterCoordinator } from '../../../replication/index.js'

const CLUSTER = 'checkout-cluster'
const GROUP = 'orders'
const VOTERS = ['orders-east', 'orders-west', 'orders-north']
const PRIMARY = 'orders-east'
const EARLIER_RELEASE_NODE = 'invoices-east'
const PRIVATE_SESSION_NODE = 'audit-standalone'
const UPGRADE_SNAPSHOT_SEQUENCE = 42n
const SESSION_TTL_MS = 60_000
const PAGE_VOTE = Symbol.for('sirannon.replication.page-vote')

async function register(coordinator: ClusterCoordinator, nodeId: string, featureLevel: number) {
  const session = await coordinator.registerNodeSession({
    clusterId: CLUSTER,
    nodeId,
    ttlMs: SESSION_TTL_MS,
    groupIds: [],
    dataBearing: true,
    voting: true,
    featureLevel,
  })
  return session.lease.id
}

async function vote(coordinator: ClusterCoordinator, id: string, nodeId: string, lease: string) {
  const savedSnapshot = {
    clusterId: CLUSTER,
    groupId: GROUP,
    featureLevel: 6,
    [PAGE_VOTE]: { id, nodeId, lease, sequence: UPGRADE_SNAPSHOT_SEQUENCE },
  }
  return coordinator.raiseFeatureLevel(savedSnapshot)
}

it('keeps a group below page replication while a node of the earlier release can take the controller lease', async () => {
  const coordinator = new InMemoryClusterCoordinator()
  const leases = new Map<string, string>()
  for (const id of VOTERS) leases.set(id, await register(coordinator, id, 6))
  await register(coordinator, PRIVATE_SESSION_NODE, 3)
  await register(coordinator, EARLIER_RELEASE_NODE, 5)
  const lease = (id: string) => leases.get(id) ?? ''
  await coordinator.createReplicationGroupState({
    clusterId: CLUSTER,
    groupId: GROUP,
    votingDataBearingNodeIds: VOTERS,
    currentPrimary: { nodeId: PRIMARY },
    primaryTerm: 1n,
    inSyncNodeIds: VOTERS,
    inSyncSessionLeases: Object.fromEntries(VOTERS.map(id => [id, lease(id)])),
    featureLevel: 5,
  })
  const read = async () => {
    const state = await coordinator.getReplicationGroupState(CLUSTER, GROUP)
    return {
      featureLevel: state?.featureLevel,
      pendingUpgrade: state?.pageUpgrade?.id,
      pageSnapshotId: state?.pageSnapshotId,
      durabilityCommitId: state?.durabilityCommitId,
      durabilityPointSeq: state?.durabilityPointSeq,
    }
  }
  const rowReplication = {
    featureLevel: 5,
    pendingUpgrade: undefined,
    pageSnapshotId: undefined,
    durabilityCommitId: undefined,
    durabilityPointSeq: 0n,
  }

  await expect(coordinator.raiseFeatureLevel({ clusterId: CLUSTER, groupId: GROUP, featureLevel: 6 })).rejects.toThrow(
    EARLIER_RELEASE_NODE,
  )
  expect(await read()).toEqual(rowReplication)

  await coordinator.deregisterNodeSession(CLUSTER, EARLIER_RELEASE_NODE)
  const first = await coordinator.raiseFeatureLevel({ clusterId: CLUSTER, groupId: GROUP, featureLevel: 6 })
  const firstId = first?.pageUpgrade?.id ?? ''
  expect(firstId).not.toBe('')
  await vote(coordinator, firstId, 'orders-east', lease('orders-east'))
  await vote(coordinator, firstId, 'orders-west', lease('orders-west'))
  await register(coordinator, EARLIER_RELEASE_NODE, 5)
  await vote(coordinator, firstId, 'orders-north', lease('orders-north'))
  expect(await read()).toEqual(rowReplication)

  await coordinator.deregisterNodeSession(CLUSTER, EARLIER_RELEASE_NODE)
  const second = await coordinator.raiseFeatureLevel({ clusterId: CLUSTER, groupId: GROUP, featureLevel: 6 })
  const secondId = second?.pageUpgrade?.id ?? ''
  expect(secondId).not.toBe('')
  for (const id of VOTERS) await vote(coordinator, secondId, id, lease(id))
  expect(await read()).toEqual({
    featureLevel: 6,
    pendingUpgrade: undefined,
    pageSnapshotId: secondId,
    durabilityCommitId: secondId,
    durabilityPointSeq: UPGRADE_SNAPSHOT_SEQUENCE,
  })
})
