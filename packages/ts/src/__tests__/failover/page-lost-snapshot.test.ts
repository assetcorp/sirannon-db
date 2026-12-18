import { randomUUID } from 'node:crypto'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { setTimeout as delay } from 'node:timers/promises'
import { expect, it } from 'vitest'
import { createEtcdCoordinator } from '../../replication/coordinator/etcd.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { EtcdOracle } from './etcd-oracle.js'
import { clusterId, ids, onEtcd, pageCluster, preferredVoter } from './page-cluster.js'

const binding = builtSirannonSqliteBindingPath()
const groupId = 'orders'
const majority = { writeConcern: { level: 'majority', timeoutMs: 8000 } } as const
const FIELDS_THAT_THE_RELEASED_CODEC_DROPS = new Set(['pageSnapshotId', 'durabilityCommitId', 'pageUpgrade'])
const CONFIRMED_BEFORE_THE_FIRST_REWRITE = [
  { id: 1, item: 'oak desk' },
  { id: 2, item: 'brass lamp' },
  { id: 3, item: 'wool rug' },
]
const CONFIRMED_BEFORE_THE_SECOND_REWRITE = [{ id: 4, item: 'walnut shelf' }]
const CONFIRMED_AFTER_THE_LAST_RESTORE = [{ id: 5, item: 'linen curtain' }]
const CONFIRMED_BEFORE_THE_STRANDED_REWRITE = [
  { id: 1, item: 'cedar chest' },
  { id: 2, item: 'clay vase' },
]
const CONFIRMED_AFTER_THE_OPERATOR_OVERWRITE = [{ id: 3, item: 'jute basket' }]
const STRANDED_HOLD_MS = 5000

function readOrders(path: string) {
  const connection = new DatabaseSync(path, { readOnly: true })
  try {
    return connection.prepare('SELECT id, item FROM orders ORDER BY id').all()
  } finally {
    connection.close()
  }
}

function stringsIn(value: unknown): string[] {
  if (!Array.isArray(value)) throw new Error(`The group record holds ${JSON.stringify(value)} for a node list`)
  return value.map(entry => String(entry))
}

function fieldsOf(value: unknown): [string, unknown][] {
  return typeof value === 'object' && value !== null ? Object.entries(value) : []
}

async function rewriteAsTheReleasedController(oracle: EtcdOracle) {
  const record = await oracle.groupRecord(groupId)
  if (!record) throw new Error('etcd holds no record for the group')
  const current = record.currentPrimary
  const former = typeof current === 'object' && current !== null && 'nodeId' in current ? String(current.nodeId) : ''
  const inSync = stringsIn(record.inSyncNodeIds).filter(id => id !== former)
  const next = inSync[0]
  if (next === undefined) throw new Error('The group has no in-sync voter to promote')
  const session = await oracle.nodeSession(next)
  const term = BigInt(String(record.primaryTerm)) + 1n
  const tails = fieldsOf(record.historyTails)
  const kept = Object.entries(record).filter(([field]) => !FIELDS_THAT_THE_RELEASED_CODEC_DROPS.has(field))
  const rewritten = {
    ...Object.fromEntries(kept),
    ...(tails.length
      ? {
          historyTails: Object.fromEntries(
            tails.map(([id, tail]) => [
              id,
              Object.fromEntries(fieldsOf(tail).filter(([field]) => field !== 'pagePosition')),
            ]),
          ),
        }
      : {}),
    currentPrimary: session?.endpoint ? { nodeId: next, endpoint: session.endpoint } : { nodeId: next },
    primaryTerm: term.toString(),
    durabilityPointSeq: '0',
    inSyncNodeIds: inSync,
    inSyncMajorityTerm: term.toString(),
    updatedAtMs: Date.now(),
  }
  await oracle.writeGroupRecord(groupId, JSON.stringify(rewritten))
  return { snapshot: String(record.pageSnapshotId), term, promoted: next }
}

it.skipIf(!binding)(
  'returns a level 6 group to majority writes after a controller of an earlier release drops its page fields twice',
  () =>
    onEtcd(async (directory, hosts) => {
      const keyPrefix = randomUUID()
      const { engines, nodes, openNode, stop, until } = pageCluster(hosts, keyPrefix, groupId, directory)
      const oracle = new EtcdOracle(hosts, keyPrefix, clusterId, groupId)
      const writer = () => engines.find(engine => engine.status().health.canWrite)
      const settled = () =>
        writer() === engines[ids.indexOf(preferredVoter(groupId))] &&
        engines.every(
          engine => engine.status().health.canRead && engine.status().coordinator?.inSyncNodeIds.length === 3,
        )
      const restoredAfter = async (rewrite: { snapshot: string; term: bigint }) => {
        const record = await oracle.groupRecord(groupId)
        return (
          record?.pageSnapshotId === rewrite.snapshot &&
          typeof record.durabilityCommitId === 'string' &&
          BigInt(String(record.primaryTerm)) >= rewrite.term
        )
      }
      try {
        await openNode(0, 6)
        await openNode(1)
        await openNode(2)
        await until(settled)
        const first = writer()
        if (!first) throw new Error('No node accepts writes')
        await first.execute('CREATE TABLE orders (id INTEGER PRIMARY KEY, item TEXT NOT NULL)', undefined, majority)
        for (const row of CONFIRMED_BEFORE_THE_FIRST_REWRITE)
          await first.execute('INSERT INTO orders VALUES (?, ?)', [row.id, row.item], majority)
        await until(settled)

        const firstRewrite = await rewriteAsTheReleasedController(oracle)
        expect(firstRewrite.snapshot).toMatch(/^[0-9a-f]{32}$/)
        await until(() => restoredAfter(firstRewrite))
        await until(settled)
        const second = writer()
        if (!second) throw new Error('No node accepts writes after the first restore')
        for (const row of CONFIRMED_BEFORE_THE_SECOND_REWRITE)
          await second.execute('INSERT INTO orders VALUES (?, ?)', [row.id, row.item], majority)

        const secondRewrite = await rewriteAsTheReleasedController(oracle)
        expect(secondRewrite.snapshot).toBe(firstRewrite.snapshot)
        await until(() => restoredAfter(secondRewrite))
        await until(settled)
        const third = writer()
        if (!third) throw new Error('No node accepts writes after the second restore')
        for (const row of CONFIRMED_AFTER_THE_LAST_RESTORE)
          await third.execute('INSERT INTO orders VALUES (?, ?)', [row.id, row.item], majority)
        await until(settled)
      } finally {
        await Promise.allSettled(nodes.map((_, i) => stop(i)))
      }
      const expected = [
        ...CONFIRMED_BEFORE_THE_FIRST_REWRITE,
        ...CONFIRMED_BEFORE_THE_SECOND_REWRITE,
        ...CONFIRMED_AFTER_THE_LAST_RESTORE,
      ]
      for (const id of ids) expect(readOrders(join(directory, `${id}.db`))).toEqual(expected)
    }),
  120_000,
)

it.skipIf(!binding)(
  'serves majority writes again once an operator names a primary for a level 6 group whose promoted node restarted before it restored its page fields',
  () =>
    onEtcd(async (directory, hosts) => {
      const keyPrefix = randomUUID()
      const { engines, errors, nodes, openNode, stop, until } = pageCluster(hosts, keyPrefix, groupId, directory)
      const oracle = new EtcdOracle(hosts, keyPrefix, clusterId, groupId)
      const operator = createEtcdCoordinator({ hosts, keyPrefix, allowInsecure: true })
      const writer = () => engines.find(engine => engine.status().health.canWrite)
      const settled = () =>
        writer() === engines[ids.indexOf(preferredVoter(groupId))] &&
        engines.every(
          engine => engine.status().health.canRead && engine.status().coordinator?.inSyncNodeIds.length === 3,
        )
      try {
        await openNode(0, 6)
        await openNode(1)
        await openNode(2)
        await until(settled)
        const first = writer()
        if (!first) throw new Error('No node accepts writes')
        await first.execute('CREATE TABLE orders (id INTEGER PRIMARY KEY, item TEXT NOT NULL)', undefined, majority)
        for (const row of CONFIRMED_BEFORE_THE_STRANDED_REWRITE)
          await first.execute('INSERT INTO orders VALUES (?, ?)', [row.id, row.item], majority)
        await until(settled)
        const primary = writer()
        if (!primary) throw new Error('No node accepts writes')
        const primaryIndex = engines.indexOf(primary)
        const replicaIndexes = [0, 1, 2].filter(i => i !== primaryIndex)

        for (const i of replicaIndexes) await stop(i)
        const rewrite = await rewriteAsTheReleasedController(oracle)
        for (const i of replicaIndexes) await openNode(i)
        const promoted = engines[ids.indexOf(rewrite.promoted)]
        if (!promoted) throw new Error(`No engine serves the promoted node ${rewrite.promoted}`)
        await until(() =>
          [...errors].some(
            error => error.startsWith(`${rewrite.promoted} `) && error.includes('lacks its page snapshot ID'),
          ),
        )
        const strandedUntil = Date.now() + STRANDED_HOLD_MS
        while (Date.now() < strandedUntil) {
          expect(writer()).toBeUndefined()
          await delay(100)
        }
        expect(await oracle.groupRecord(groupId)).not.toHaveProperty('pageSnapshotId')
        await expect(
          promoted.execute('INSERT INTO orders VALUES (?, ?)', [99, 'refused stool'], majority),
        ).rejects.toHaveProperty('code')

        const stranded = await operator.getReplicationGroupState(clusterId, groupId)
        if (!stranded) throw new Error('The coordinator holds no state for the group')
        const named = replicaIndexes.map(i => ids[i]).find(id => id !== rewrite.promoted)
        if (!named) throw new Error('No restarted node remains to name as primary')
        expect(readOrders(join(directory, `${named}.db`))).toEqual(CONFIRMED_BEFORE_THE_STRANDED_REWRITE)
        const session = await operator.getLiveNodeSession(clusterId, named)
        if (!session) throw new Error(`${named} holds no live session`)
        const overwrite = {
          clusterId,
          groupId,
          votingDataBearingNodeIds: stranded.votingDataBearingNodeIds,
          featureLevel: stranded.featureLevel,
          compatibility: stranded.compatibility,
          currentPrimary: session.endpoint ? { nodeId: named, endpoint: session.endpoint } : { nodeId: named },
          primaryTerm: stranded.primaryTerm + 1n,
          inSyncNodeIds: [named],
          inSyncSessionLeases: { [named]: session.lease.id },
        }
        await operator.setReplicationGroupState(overwrite)
        await until(async () => {
          const record = await oracle.groupRecord(groupId)
          return (
            record?.pageSnapshotId === rewrite.snapshot &&
            typeof record.durabilityCommitId === 'string' &&
            BigInt(String(record.primaryTerm)) >= overwrite.primaryTerm
          )
        })
        await until(settled)

        const restored = await oracle.groupRecord(groupId)
        const formerPrimary = ids[primaryIndex]
        const formerSession = await operator.getLiveNodeSession(clusterId, formerPrimary)
        if (!formerSession) throw new Error(`${formerPrimary} holds no live session`)
        await expect(
          operator.setReplicationGroupState({
            ...overwrite,
            currentPrimary: { nodeId: formerPrimary },
            primaryTerm: BigInt(String(restored?.primaryTerm)) + 1n,
            inSyncNodeIds: [formerPrimary],
            inSyncSessionLeases: { [formerPrimary]: formerSession.lease.id },
          }),
        ).rejects.toThrow('Page replication requires a verified snapshot')
        expect(await oracle.groupRecord(groupId)).toMatchObject({
          currentPrimary: restored?.currentPrimary,
          primaryTerm: restored?.primaryTerm,
          pageSnapshotId: rewrite.snapshot,
        })

        const recovered = writer()
        if (!recovered) throw new Error('No node accepts writes after the operator overwrite')
        for (const row of CONFIRMED_AFTER_THE_OPERATOR_OVERWRITE)
          await recovered.execute('INSERT INTO orders VALUES (?, ?)', [row.id, row.item], majority)
        await until(settled)
      } finally {
        await Promise.allSettled(nodes.map((_, i) => stop(i)))
        await operator.close()
      }
      const expected = [...CONFIRMED_BEFORE_THE_STRANDED_REWRITE, ...CONFIRMED_AFTER_THE_OPERATOR_OVERWRITE]
      for (const id of ids) expect(readOrders(join(directory, `${id}.db`))).toEqual(expected)
    }),
  120_000,
)
