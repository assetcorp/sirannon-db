import { randomUUID } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { expect, it, vi } from 'vitest'
import type { ChangeEvent } from '../../core/types.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { cleanupRunResources, failoverRunPrefix, startEtcdCluster } from './docker.js'
import { saveEtcdBackup, startEtcdFromBackup } from './etcd-restore.js'
import { clusterId, ids, onEtcd, pageCluster } from './page-cluster.js'
import {
  all,
  everyCopyInSync,
  expectConfirmedThenAfter,
  groupPreferring,
  INSERT_ITEM,
  LAPSED_SESSION_MS,
  labelsIn,
  majority,
  promoteVoterBehindDurabilityPoint,
  returnFormerPrimary,
  saveAtMajority,
  stopAll,
  stopFormerPrimaryWithUnconfirmedWrites,
  UNCONFIRMED,
  unsafeReportsOf,
  writerOf,
} from './takeover-scenarios.js'

const binding = builtSirannonSqliteBindingPath()
const externalEtcd = process.env.SIRANNON_ETCD_ENDPOINT
const SECOND_REPORT_WINDOW_MS = 7000

it.skipIf(!binding).each([
  { featureLevel: 6, startsSecondTerm: true, unconfirmed: UNCONFIRMED.slice(0, 1) },
  { featureLevel: 7, startsSecondTerm: true, unconfirmed: UNCONFIRMED },
  { featureLevel: 7, startsSecondTerm: false, unconfirmed: UNCONFIRMED },
] as const)(
  'returns to service with every confirmed write after a former primary with an unconfirmed write rejoins a later term: %o',
  options =>
    onEtcd(async (directory, hosts) => {
      const { cluster, link, confirmed } = await returnFormerPrimary(directory, hosts, options)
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

it.skipIf(!binding)(
  'accepts no write at level 6 and reports NO_SAFE_PRIMARY once from each voter that cannot prove that it holds every confirmed write',
  () =>
    onEtcd(async (directory, hosts) => {
      const { cluster, groupId, link, other, confirmed } = await returnFormerPrimary(directory, hosts, {
        startsSecondTerm: false,
      })
      try {
        const reports = [unsafeReportsOf(cluster, 0), unsafeReportsOf(cluster, other)]
        await cluster.until(() => reports.every(entries => entries.length > 0))
        const version = (await cluster.coordinators[0].getReplicationGroupState(clusterId, groupId))?.version
        await delay(SECOND_REPORT_WINDOW_MS)
        expect((await cluster.coordinators[0].getReplicationGroupState(clusterId, groupId))?.version).toBe(version)
        expect(reports).toEqual([['NO_SAFE_PRIMARY takeover'], ['NO_SAFE_PRIMARY takeover']])
        expect(writerOf(cluster, [0, 1, 2])).toBeUndefined()
      } finally {
        await stopAll(cluster)
        await link.close()
      }
      expect(labelsIn(directory, ids[other])).toEqual(confirmed)
    }),
)

it.skipIf(!binding).each([6, 7] as const)(
  'keeps a former primary that lacks the durability commit out of duty at level %i while an operator marks every other voter as faulted',
  featureLevel =>
    onEtcd(async (directory, hosts) => {
      const { cluster, groupId, link, promoted, other, confirmed } = await stopFormerPrimaryWithUnconfirmedWrites(
        directory,
        hosts,
        { featureLevel, startsSecondTerm: true, unconfirmed: UNCONFIRMED },
      )
      try {
        await cluster.openNode(0)
        const reports = unsafeReportsOf(cluster, 0)
        for (const i of [promoted, other])
          await cluster.coordinators[0].updateNodeMaintenance({ clusterId, groupId, nodeId: ids[i], faulted: true })
        await cluster.until(() => {
          expect(writerOf(cluster, [0])).toBeUndefined()
          return reports.length > 0
        })
      } finally {
        await stopAll(cluster)
        await link.close()
      }
      expect(labelsIn(directory, ids[0])).toEqual(['shared', ...UNCONFIRMED])
      for (const i of [promoted, other]) expect(labelsIn(directory, ids[i])).toEqual(confirmed)
    }),
)

it.skipIf(!binding)(
  'promotes an in-sync voter that lacks unconfirmed writes and gives its subscribers sequences above the previous durability point',
  () =>
    onEtcd(async (directory, hosts) => {
      const { cluster, link, oracle, previousPoint } = await promoteVoterBehindDurabilityPoint(
        directory,
        hosts,
        randomUUID(),
        groupPreferring(ids[1]),
      )
      const { engines, openNode, until } = cluster
      const written = ['after-1', 'after-2']
      try {
        expect((await oracle.group())?.durabilityPointSeq).toBeLessThan(previousPoint)
        await openNode(2)
        await openNode(1)
        await until(() => engines[1].status().health.canWrite)
        await everyCopyInSync(cluster)
        const seen = new Map<number, ChangeEvent[]>()
        for (const i of [0, 1, 2]) {
          const events: ChangeEvent[] = []
          seen.set(i, events)
          await engines[i].database.watch('items')
          engines[i].database.on('items').subscribe(event => events.push(event))
        }
        for (const label of written) await engines[1].execute(INSERT_ITEM, [label], all)
        const rows = ['shared', ...written].map((label, i) => ({ id: i + 1, label }))
        await vi.waitFor(
          () => {
            const received = [...seen].map(([i, events]) => ({ i, rows: events.map(event => event.row) }))
            expect(received).toEqual([0, 1, 2].map(i => ({ i, rows })))
          },
          { timeout: 15_000 },
        )
        for (const events of seen.values()) expect(events.slice(1).every(event => event.seq > previousPoint)).toBe(true)
      } finally {
        await stopAll(cluster)
        await link.close()
      }
      for (const nodeId of ids) expect(labelsIn(directory, nodeId)).toEqual(['shared', ...written])
    }),
)

it.skipIf(!binding || externalEtcd)(
  'keeps a former primary out of duty when an operator restores an etcd backup from before a later term confirmed writes',
  async () => {
    const directory = await mkdtemp(join(tmpdir(), 'page-takeover-'))
    const prefix = failoverRunPrefix()
    const keyPrefix = randomUUID()
    const groupId = groupPreferring(ids[1])
    const confirmed = ['shared', 'confirmed-1', 'confirmed-2']
    try {
      const etcd = await startEtcdCluster(prefix)
      let backup = ''
      const { cluster, link } = await promoteVoterBehindDurabilityPoint(
        directory,
        etcd.endpoints,
        keyPrefix,
        groupId,
        async () => {
          backup = await saveEtcdBackup(etcd, directory)
        },
      )
      try {
        await cluster.openNode(2)
        await cluster.until(() => !!cluster.engines[0].status().coordinator?.inSyncNodeIds.includes(ids[2]))
        for (const label of confirmed.slice(1)) await cluster.engines[0].execute(INSERT_ITEM, [label], majority)
      } finally {
        await stopAll(cluster)
        await link.close()
      }

      const restored = pageCluster([await startEtcdFromBackup(prefix, backup)], keyPrefix, groupId, directory)
      await delay(LAPSED_SESSION_MS)
      try {
        for (const i of [1, 0, 2]) await restored.openNode(i)
        const reports = [unsafeReportsOf(restored, 0), unsafeReportsOf(restored, 2)]
        await restored.until(() => {
          expect(writerOf(restored, [0, 1, 2])).toBeUndefined()
          return reports.every(entries => entries.length > 0)
        })
        expect(reports).toEqual([['NO_SAFE_PRIMARY takeover'], ['NO_SAFE_PRIMARY takeover']])
      } finally {
        await stopAll(restored)
      }
      for (const i of [0, 2]) expect(labelsIn(directory, ids[i])).toEqual(confirmed)
    } finally {
      await cleanupRunResources(prefix)
      await rm(directory, { force: true, recursive: true })
    }
  },
)
