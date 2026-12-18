import { randomUUID } from 'node:crypto'
import { join } from 'node:path'
import { expect, it } from 'vitest'
import type { SirannonServer } from '../../server/server.js'
import {
  DATABASE_ID,
  DEVICE,
  deviceChange,
  deviceCursors,
  NOTES_DDL,
  push,
  storedNotes,
  wireBatch,
} from '../e2e/device-sync-server/harness.js'
import { listenOnLoopback } from '../e2e/lib/listening-server.js'
import { RawDeviceClient } from '../e2e/lib/raw-device-client.js'
import { errorCodeOf } from '../e2e/lib/served-registry.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { clusterId, ids, onEtcd, pageCluster } from './page-cluster.js'

const binding = builtSirannonSqliteBindingPath()
const all = { writeConcern: { level: 'all', timeoutMs: 8000 } } as const
const authenticate = () => ({ userId: 'u_amara' })

function packing(id: number, body: string) {
  return deviceChange({ id, txId: 'tx-packing', newData: { id, body } })
}

function sequencedBatch(changes: ReturnType<typeof deviceChange>[], firstSeq: number, txContinues: boolean) {
  const batch = wireBatch(changes, { fromSeq: String(firstSeq) })
  const wired = (batch.changes as Array<Record<string, unknown>>).map((change, at) => ({
    ...change,
    seq: String(firstSeq + at),
  }))
  return { ...batch, changes: wired, ...(txContinues ? { txContinues: true } : {}) }
}

it.skipIf(!binding)('accepts a device push after a push that the primary refused', () =>
  onEtcd(async (directory, hosts) => {
    const { registries, nodes, engines, openNode, stop, until } = pageCluster(
      hosts,
      randomUUID(),
      DATABASE_ID,
      directory,
    )
    let server: SirannonServer<{ userId: string }> | undefined
    try {
      for (const [i] of ids.entries()) await openNode(i, i === 0 ? 6 : undefined)
      await until(
        () =>
          engines[0].status().health.canWrite &&
          engines.every(engine => engine.status().coordinator?.inSyncNodeIds.length === 3),
      )
      await engines[0].execute(NOTES_DDL, undefined, all)
      server = await listenOnLoopback(registries[0], { acceptDeviceSync: true, authenticate })
      const base = `http://127.0.0.1:${server.listeningPort}`

      const refused = await push(base, wireBatch([deviceChange({ table: 'archived_notes', id: 1 })]))
      expect([refused.status, errorCodeOf(refused.body)]).toEqual([400, 'BATCH_VALIDATION_ERROR'])

      const firstPart = await push(base, sequencedBatch([packing(2, 'Passport'), packing(3, 'Charger')], 1, true))
      expect([firstPart.status, firstPart.body]).toEqual([200, { applied: 0, skipped: 0, conflicts: 0 }])
      const lastPart = await push(base, sequencedBatch([packing(4, 'Tickets')], 3, false))
      expect([lastPart.status, lastPart.body]).toEqual([200, { applied: 3, skipped: 0, conflicts: 0 }])

      const expected = [
        { id: 2, body: 'Passport' },
        { id: 3, body: 'Charger' },
        { id: 4, body: 'Tickets' },
      ]
      await until(() =>
        ids.every(id => JSON.stringify(storedNotes(join(directory, `${id}.db`))) === JSON.stringify(expected)),
      )
      for (const id of ids) expect(storedNotes(join(directory, `${id}.db`))).toEqual(expected)
    } finally {
      await server?.close()
      await Promise.allSettled(nodes.map((_, i) => stop(i)))
    }
  }),
)

it.skipIf(!binding)('sends a device to the primary and keeps its cursor moving after the primary changes', () =>
  onEtcd(async (directory, hosts) => {
    const { registries, coordinators, nodes, engines, openNode, stop, until } = pageCluster(
      hosts,
      randomUUID(),
      DATABASE_ID,
      directory,
    )
    const servers: SirannonServer<{ userId: string }>[] = []
    const clients: RawDeviceClient[] = []
    const connect = async (i: number) => {
      const server = servers[i]
      if (!server) throw new Error(`No server listens for ${ids[i]}`)
      const client = await RawDeviceClient.connect(server.listeningPort, DATABASE_ID)
      clients.push(client)
      return client
    }
    const subscribe = (client: RawDeviceClient, sinceSeq?: bigint) =>
      client.request({
        type: 'subscribe',
        id: 'notes-feed',
        tables: ['notes'],
        deviceId: DEVICE,
        ...(sinceSeq === undefined ? {} : { sinceSeq: sinceSeq.toString() }),
      })
    const ack = (client: RawDeviceClient, seq: bigint) =>
      client.request({ type: 'ack', id: client.nextId(), deviceId: DEVICE, seq: seq.toString() })
    const cursorIn = (i: number) => deviceCursors(join(directory, `${ids[i]}.db`))
    try {
      for (const [i] of ids.entries()) await openNode(i, i === 0 ? 6 : undefined)
      await until(
        () =>
          engines[0].status().health.canWrite &&
          engines.every(engine => engine.status().coordinator?.inSyncNodeIds.length === 3),
      )
      await engines[0].execute(NOTES_DDL, undefined, all)
      for (const registry of registries)
        servers.push(await listenOnLoopback(registry, { acceptDeviceSync: true, authenticate }))

      const onReplica = await subscribe(await connect(1))
      expect([onReplica.type, errorCodeOf(onReplica)]).toEqual(['error', 'STALE_PRIMARY'])

      const device = await connect(0)
      expect((await subscribe(device)).type).toBe('subscribed')
      await engines[0].execute("INSERT INTO notes VALUES (1, 'Packing list')", undefined, all)
      await device.waitForEvents('notes-feed', 1)
      const [first] = device.eventsFor('notes-feed')
      expect(first?.row).toMatchObject({ id: 1, body: 'Packing list' })
      const firstSeq = first?.seq ?? 0n
      expect(await ack(device, firstSeq)).toMatchObject({ type: 'result', data: { acked: true } })
      expect(cursorIn(0)).toEqual([{ device_id: DEVICE, acked_seq: firstSeq }])

      await nodes[0].setDraining(true)
      await until(async () => {
        const state = await coordinators[0].getReplicationGroupState(clusterId, DATABASE_ID)
        const primary = state?.currentPrimary?.nodeId
        return !!primary && primary !== ids[0] && !!engines[ids.indexOf(primary)]?.status().health.canWrite
      })
      const state = await coordinators[0].getReplicationGroupState(clusterId, DATABASE_ID)
      const next = ids.indexOf(state?.currentPrimary?.nodeId ?? '')

      const stale = await ack(device, firstSeq)
      expect(errorCodeOf(stale)).toBe('STALE_PRIMARY')
      await device.waitForClose()
      expect(device.closeCode).toBe(1011)
      const refused = await subscribe(await connect(0), firstSeq)
      expect(errorCodeOf(refused)).toBe('STALE_PRIMARY')

      const moved = await connect(next)
      expect((await subscribe(moved, firstSeq)).type).toBe('subscribed')
      await engines[next].execute("INSERT INTO notes VALUES (2, 'Passport')", undefined, all)
      await moved.waitForEvents('notes-feed', 1)
      const [second] = moved.eventsFor('notes-feed')
      expect(second?.row).toMatchObject({ id: 2, body: 'Passport' })
      const secondSeq = second?.seq ?? 0n
      expect(secondSeq).toBeGreaterThan(firstSeq)
      expect(await ack(moved, secondSeq)).toMatchObject({ type: 'result', data: { acked: true } })
      expect(cursorIn(next)).toEqual([{ device_id: DEVICE, acked_seq: secondSeq }])
    } finally {
      for (const client of clients) client.destroy()
      await Promise.allSettled(servers.map(server => server.close()))
      await Promise.allSettled(nodes.map((_, i) => stop(i)))
    }
  }),
)
