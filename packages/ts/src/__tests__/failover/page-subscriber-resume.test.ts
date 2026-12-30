import { randomUUID } from 'node:crypto'
import { join } from 'node:path'
import { InterceptingCall, type Interceptor, status } from '@grpc/grpc-js'
import type { ITxnRequest } from 'etcd3'
import { expect, it } from 'vitest'
import type { SirannonServer } from '../../server/server.js'
import { listenOnLoopback } from '../e2e/lib/listening-server.js'
import { RawDeviceClient } from '../e2e/lib/raw-device-client.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { clusterId, ids, onEtcd, pageCluster } from './page-cluster.js'
import { readRowsInSeparateProcess } from './read-rows.js'
import {
  all,
  type Cluster,
  everyCopyInSync,
  groupPreferring,
  INSERT_ITEM,
  labelsIn,
  local,
  majority,
  proxiedNode,
  seedGroup,
  stopAll,
  UNCONFIRMED,
  writerAmong,
} from './takeover-scenarios.js'

const binding = builtSirannonSqliteBindingPath()
const CREATE_ITEMS = 'CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)'
const FEED = 'items-feed'
const DEVICE = 'd'.repeat(32)
const OTHER_DEVICE = 'e'.repeat(32)
const CONFIRMED = Array.from({ length: UNCONFIRMED.length + 3 }, (_, i) => `confirmed-${i + 1}`)
const UNACKNOWLEDGED_LIMIT = 10
const INTERNAL_ERROR = 1011
const SHORT_RETENTION = { cdcRetention: 400, cdcPollInterval: 5 }
const FEWER_READS_WITHIN_RETENTION = { ...SHORT_RETENTION, cdcPollInterval: 100 }
const READS_AFTER_RETENTION = { ...SHORT_RETENTION, cdcPollInterval: 3_000 }
const retentionOf = (i: number) => (i === 2 ? FEWER_READS_WITHIN_RETENTION : SHORT_RETENTION)

class RefusedGroupReads {
  refusing = false
  refused = 0

  constructor(private readonly groupKey: string) {}

  readonly intercept: Interceptor = (options, nextCall) => {
    const call = nextCall(options)
    if (!options.method_definition.path.endsWith('/Txn')) return new InterceptingCall(call)
    let refuses = false
    return new InterceptingCall(call, {
      sendMessage: (request: ITxnRequest, forward) => {
        const keys = request.success?.map(op => op.request_range?.key?.toString()) ?? []
        refuses = this.refusing && keys.includes(this.groupKey)
        if (refuses) this.refused += 1
        forward(request)
      },
      start: (metadata, _listener, next) => {
        next(metadata, {
          onReceiveStatus: (result, forward) =>
            forward(refuses ? { ...result, code: status.PERMISSION_DENIED, details: 'etcdserver: refused' } : result),
        })
      },
    })
  }
}

function subscribersOf({ registries, engines }: Cluster, groupId: string) {
  const servers: SirannonServer<{ userId: string }>[] = []
  const clients: RawDeviceClient[] = []
  return {
    async serve(i: number) {
      const server = await listenOnLoopback(registries[i], {
        acceptSql: true,
        acceptDeviceSync: true,
        authenticate: () => ({ userId: 'u_amara' }),
        maxUnacknowledgedChanges: UNACKNOWLEDGED_LIMIT,
      })
      servers.push(server)
      return server.listeningPort
    },
    async subscribe(port: number, sinceSeq?: bigint, fields: Record<string, unknown> = {}) {
      const client = await RawDeviceClient.connect(port, groupId)
      clients.push(client)
      const resume = sinceSeq === undefined ? {} : { sinceSeq: sinceSeq.toString() }
      const target = fields.deviceId === undefined ? { table: 'items' } : { tables: ['items'] }
      const reply = await client.request({ type: 'subscribe', id: FEED, ...target, ...resume, ...fields })
      expect(reply.type).toBe('subscribed')
      return { client, reply }
    },
    async subscribeInProcess(i: number) {
      const { database } = engines[i]
      const received = { labels: [] as unknown[], errors: [] as Error[], rowsAtError: [] as Promise<unknown>[] }
      await database.watch('items')
      database.on('items').subscribe(event => received.labels.push(event.row.label), {
        onError: error => {
          received.errors.push(error)
          const rows = database.query('SELECT label FROM items ORDER BY id')
          rows.catch(() => {})
          received.rowsAtError.push(rows)
        },
      })
      return received
    },
    async close() {
      for (const client of clients) client.destroy()
      await Promise.allSettled(servers.map(server => server.close()))
    },
  }
}

const labels = (client: RawDeviceClient) => client.eventsFor(FEED).map(event => event.row.label)

async function receives(client: RawDeviceClient, expected: string[]) {
  await client.waitForEvents(FEED, expected.length)
  expect(labels(client)).toEqual(expected)
}

async function closesForResync(client: RawDeviceClient) {
  await client.waitForClose()
  expect(client.closeCode).toBe(INTERNAL_ERROR)
}

it.skipIf(!binding)(
  'tells every subscriber that holds changes of a former primary to resync, and replays each confirmed change to the others',
  () =>
    onEtcd(async (directory, hosts) => {
      const groupId = groupPreferring(ids[0])
      const cluster = pageCluster(hosts, randomUUID(), groupId, directory)
      const { engines, nodes, until } = cluster
      const link = await proxiedNode(cluster, 0)
      const { serve, subscribe, subscribeInProcess, close } = subscribersOf(cluster, groupId)
      try {
        await seedGroup(cluster, directory, groupId, 6)
        await everyCopyInSync(cluster)
        const formerPort = await serve(0)
        const follower = await subscribe(formerPort)
        const device = await subscribe(formerPort, undefined, { deviceId: DEVICE })
        const inProcess = await subscribeInProcess(0)
        const live = await engines[0].database.live('SELECT label FROM items ORDER BY id')
        await engines[0].execute(INSERT_ITEM, ['shared'], all)
        link.refuse(true)
        link.cut()
        for (const label of UNCONFIRMED) await engines[0].execute(INSERT_ITEM, [label], local)
        for (const { client } of [follower, device]) await receives(client, ['shared', ...UNCONFIRMED])
        const [shared, ...withdrawn] = follower.client.eventsFor(FEED).map(event => event.seq)

        await nodes[0].setDraining(true)
        const promoted = await writerAmong(cluster, [1, 2])
        const port = await serve(promoted)
        const beforeFirstWrite = await subscribe(port, withdrawn.at(-1))
        expect(beforeFirstWrite.reply.resync).toBe(true)
        for (const label of CONFIRMED) await engines[promoted].execute(INSERT_ITEM, [label], majority)
        await receives(beforeFirstWrite.client, CONFIRMED)

        const epoch = follower.reply.epoch
        for (const seq of withdrawn) {
          for (const fields of [{}, { epoch }, { deviceId: DEVICE }, { deviceId: DEVICE, epoch }]) {
            const { client, reply } = await subscribe(port, seq, fields)
            expect({ seq, fields, resync: reply.resync }).toEqual({ seq, fields, resync: true })
            client.destroy()
          }
        }

        const resumed = await subscribe(port, shared, { epoch })
        const staged = await subscribe(port, shared, { epoch, deviceId: OTHER_DEVICE, stagedStream: true })
        for (const { client, reply } of [resumed, staged]) {
          expect(reply.resync).toBeUndefined()
          await receives(client, CONFIRMED)
        }
        const latest = resumed.client.eventsFor(FEED).at(-1)?.seq
        expect((await subscribe(port, latest, { epoch })).reply.resync).toBeUndefined()

        link.refuse(false)
        await closesForResync(follower.client)
        await nodes[0].setDraining(false)
        await everyCopyInSync(cluster)
        const returned = await subscribe(formerPort, withdrawn.at(-1), { epoch })
        expect(returned.reply.resync).toBe(true)
        expect(inProcess.errors).toMatchObject([{ code: 'CDC_ERROR' }])
        await until(() => inProcess.labels.length === 1 + UNCONFIRMED.length + CONFIRMED.length)
        expect(inProcess.labels).toEqual(['shared', ...UNCONFIRMED, ...CONFIRMED])
        const rows = ['shared', ...CONFIRMED].map(label => ({ label }))
        await until(() => JSON.stringify(live.getState()).includes(JSON.stringify(rows)))
        await live.close()
      } finally {
        await close()
        await stopAll(cluster)
        await link.close()
      }
      for (const nodeId of ids) expect(labelsIn(directory, nodeId)).toEqual(['shared', ...CONFIRMED])
    }),
)

it.skipIf(!binding).each([
  { returns: 'takes a full copy', maxPendingBatches: 1 },
  { returns: 'receives the missing commits', maxPendingBatches: 1_000 },
])(
  'tells every subscriber of a replica to resync when the group deletes changes that the replica lacks before it $returns',
  ({ maxPendingBatches }) =>
    onEtcd(async (directory, hosts) => {
      const groupId = groupPreferring(ids[0])
      const cluster = pageCluster(hosts, randomUUID(), groupId, directory)
      const { engines, openNode, until } = cluster
      const { serve, subscribe, subscribeInProcess, close } = subscribersOf(cluster, groupId)
      const retained = () =>
        readRowsInSeparateProcess(join(directory, `${ids[0]}.db`), 'SELECT seq FROM _sirannon_changes').length
      try {
        for (const i of ids.keys()) await openNode(i, i === 0 ? 6 : undefined, { maxPendingBatches }, retentionOf(i))
        await everyCopyInSync(cluster)
        await engines[0].execute(CREATE_ITEMS, [], all)
        await engines[0].database.watch('items')
        const port = await serve(2)
        const follower = await subscribe(port)
        const inProcess = await subscribeInProcess(2)
        const live = await engines[2].database.live('SELECT label FROM items ORDER BY id')
        await engines[0].execute(INSERT_ITEM, ['shared'], all)
        await receives(follower.client, ['shared'])
        await until(() => inProcess.labels.length === 1)
        const cursor = follower.client.eventsFor(FEED)[0].seq

        await engines[2].stop()
        for (const label of CONFIRMED) await engines[0].execute(INSERT_ITEM, [label], majority)
        await until(() => retained() === 0)
        expect(inProcess.errors).toEqual([])
        await engines[2].start()
        await everyCopyInSync(cluster)
        const rows = ['shared', ...CONFIRMED].map(label => ({ label }))
        await until(() => labelsIn(directory, ids[2]).length === rows.length)
        await closesForResync(follower.client)

        const returned = await subscribe(port, cursor, { epoch: follower.reply.epoch })
        expect(returned.reply).toMatchObject({ resync: true, epoch: follower.reply.epoch })
        await until(() => inProcess.errors.length > 0)
        expect(await inProcess.rowsAtError[0]).toEqual(rows)
        await until(() => JSON.stringify(live.getState()).includes(JSON.stringify(rows)))
        await engines[0].execute(INSERT_ITEM, ['later'], all)
        await receives(returned.client, ['later'])
        await until(() => inProcess.labels.at(-1) === 'later')
        expect(inProcess.errors).toMatchObject([{ code: 'CDC_ERROR' }])
        await live.close()
      } finally {
        await close()
        await stopAll(cluster)
      }
    }),
)

it.skipIf(!binding).each([
  {
    returns: 'receives the missing commits',
    maxPendingBatches: 1_000,
    statement: INSERT_ITEM,
    errors: [{ code: 'CDC_ERROR' }],
  },
  { returns: 'takes a full copy', maxPendingBatches: 1, statement: INSERT_ITEM, errors: [{ code: 'CDC_ERROR' }] },
  { returns: 'takes a full copy without a missing change', maxPendingBatches: 1, statement: 'ANALYZE', errors: [] },
])(
  'tells a subscription that starts on an empty change log to read again only for missing changes when the replica $returns',
  ({ maxPendingBatches, statement, errors }) =>
    onEtcd(async (directory, hosts) => {
      const groupId = groupPreferring(ids[0])
      const cluster = pageCluster(hosts, randomUUID(), groupId, directory)
      const { engines, openNode, until } = cluster
      const { subscribeInProcess, close } = subscribersOf(cluster, groupId)
      const count = (nodeId: string, from: string) =>
        readRowsInSeparateProcess(join(directory, `${nodeId}.db`), `SELECT rowid FROM ${from}`).length
      try {
        for (const i of ids.keys()) await openNode(i, i === 0 ? 6 : undefined, { maxPendingBatches }, retentionOf(i))
        await everyCopyInSync(cluster)
        await engines[0].execute(CREATE_ITEMS, [], all)
        await engines[0].database.watch('items')
        await engines[0].execute(INSERT_ITEM, ['before'], all)
        await until(() => ids.every(nodeId => count(nodeId, '_sirannon_changes') === 0))
        const inProcess = await subscribeInProcess(2)
        await new Promise(resolve => setTimeout(resolve, SHORT_RETENTION.cdcRetention))

        await engines[2].stop()
        for (const label of CONFIRMED)
          await engines[0].execute(statement, statement === INSERT_ITEM ? [label] : [], majority)
        await until(() => count(ids[0], '_sirannon_changes') === 0)
        await engines[2].start()
        await everyCopyInSync(cluster)
        await until(() => count(ids[2], 'items') === count(ids[0], 'items'))
        const receivedEveryChange = () => CONFIRMED.every(label => inProcess.labels.includes(label))
        await until(() => inProcess.errors.length === errors.length || receivedEveryChange())
        const expectedErrors = receivedEveryChange() ? [] : errors
        await engines[0].execute(INSERT_ITEM, ['later'], all)
        await until(() => inProcess.labels.at(-1) === 'later')
        if (errors.length === 0) expect(inProcess.labels).toEqual(['later'])
        expect(inProcess.errors).toMatchObject(expectedErrors)
      } finally {
        await close()
        await stopAll(cluster)
      }
    }),
)

it.skipIf(!binding)('tells a subscription to read again once the coordinator answers, although no write follows', () =>
  onEtcd(async (directory, hosts) => {
    const groupId = groupPreferring(ids[0])
    const keyPrefix = randomUUID()
    const cluster = pageCluster(hosts, keyPrefix, groupId, directory)
    const { engines, openNode, until } = cluster
    const { subscribeInProcess, close } = subscribersOf(cluster, groupId)
    const coordinator = new RefusedGroupReads(`${keyPrefix}/clusters/${clusterId}/groups/${groupId}`)
    cluster.interceptCoordinator(2, coordinator.intercept)
    const retained = () =>
      readRowsInSeparateProcess(join(directory, `${ids[2]}.db`), 'SELECT seq FROM _sirannon_changes').length
    try {
      for (const i of ids.keys())
        await openNode(i, i === 0 ? 6 : undefined, {}, i === 2 ? READS_AFTER_RETENTION : SHORT_RETENTION)
      await everyCopyInSync(cluster)
      await engines[0].execute(CREATE_ITEMS, [], all)
      await engines[0].database.watch('items')
      const inProcess = await subscribeInProcess(2)
      coordinator.refusing = true
      for (const label of CONFIRMED) await engines[0].execute(INSERT_ITEM, [label], all)
      await until(() => retained() === 0 && coordinator.refused > 0)
      await new Promise(resolve => setTimeout(resolve, READS_AFTER_RETENTION.cdcPollInterval * 2))
      expect(inProcess.errors).toEqual([])

      coordinator.refusing = false
      await until(() => inProcess.errors.length > 0)
      expect(await inProcess.rowsAtError[0]).toEqual(CONFIRMED.map(label => ({ label })))
      expect(inProcess.errors).toMatchObject([{ code: 'CDC_ERROR' }])
    } finally {
      await close()
      await stopAll(cluster)
    }
  }),
)

it.skipIf(!binding)(
  "tells every subscriber of a replica to resync when page replication replaces the replica's change log with the primary's",
  () =>
    onEtcd(async (directory, hosts) => {
      const groupId = groupPreferring(ids[0])
      const cluster = pageCluster(hosts, randomUUID(), groupId, directory)
      const { coordinators, engines, until } = cluster
      const { serve, subscribe, subscribeInProcess, close } = subscribersOf(cluster, groupId)
      const level = async () => (await coordinators[0].getReplicationGroupState(clusterId, groupId))?.featureLevel
      try {
        await seedGroup(cluster, directory, groupId, 5)
        await everyCopyInSync(cluster)
        const port = await serve(1)
        const follower = await subscribe(port)
        const onReplica = await subscribeInProcess(1)
        const withoutServer = await subscribeInProcess(2)
        const onPrimary = await subscribeInProcess(0)
        const inProcess = [onPrimary, onReplica, withoutServer]
        await engines[0].execute(INSERT_ITEM, ['before'], all)
        await receives(follower.client, ['before'])
        await until(() => inProcess.every(received => received.labels.length === 1))

        await coordinators[0].raiseFeatureLevel({ clusterId, groupId, featureLevel: 6 })
        await closesForResync(follower.client)
        await until(async () => (await level()) === 6)
        await everyCopyInSync(cluster)

        const cursor = follower.client.eventsFor(FEED)[0].seq
        const returned = await subscribe(port, cursor, { epoch: follower.reply.epoch })
        expect(returned.reply.resync).toBe(true)
        const fromPrimary = await subscribe(await serve(0))
        expect(returned.reply.epoch).toBe(fromPrimary.reply.epoch)
        expect(returned.reply.epoch).not.toBe(follower.reply.epoch)
        await engines[0].execute(INSERT_ITEM, ['after'], all)
        for (const { client } of [returned, fromPrimary]) await receives(client, ['after'])
        await until(() => inProcess.every(received => received.labels.length === 2))
        for (const received of inProcess) expect(received.labels).toEqual(['before', 'after'])
        expect(onPrimary.errors).toEqual([])
        for (const { errors } of [onReplica, withoutServer]) expect(errors).toMatchObject([{ code: 'CDC_ERROR' }])
      } finally {
        await close()
        await stopAll(cluster)
      }
    }),
)
