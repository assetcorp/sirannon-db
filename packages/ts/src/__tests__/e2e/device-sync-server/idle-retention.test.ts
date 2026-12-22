import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { createRequire } from 'node:module'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import type { ServerOptions } from '../../../core/types.js'
import { encodeHlc } from '../lib/device-sync-oracle.js'
import type { RawDeviceClient } from '../lib/raw-device-client.js'
import {
  releaseServedRegistries,
  scratchDirectory,
  serveRegistry,
  trackedRegistry,
  waitUntil,
} from '../lib/served-registry.js'
import {
  DATABASE_ID,
  DEVICE,
  type DeviceServer,
  destroyClients,
  deviceChange,
  deviceCursors,
  openNotesDatabase,
  pause,
  push,
  serverChangeLog,
  serverMeta,
  startDeviceServer,
  storedNotes,
  wireBatch,
  writeAroundSirannon,
} from './harness.js'

const HOUR_MS = 3_600_000
const RESUME_WINDOW_MS = 4_000

const servers: DeviceServer[] = []

afterEach(async () => {
  for (const server of servers.splice(0)) destroyClients(server)
  await releaseServedRegistries()
})

async function serve(directory: string, cdcRetention: number, options: ServerOptions = {}): Promise<DeviceServer> {
  const served = await startDeviceServer({
    directory,
    database: { cdcPollInterval: 5, cdcRetention },
    server: { authenticate: () => ({ userId: 'subscriber' }), ...options },
  })
  servers.push(served)
  return served
}

const HOLD_WRITE_LOCK = `
  const [module, path, holdMs] = process.argv.slice(1)
  const db = new (require(module))(path)
  db.exec('BEGIN IMMEDIATE; CREATE TABLE job_runs (id INTEGER PRIMARY KEY)')
  console.log('writing')
  setTimeout(() => { db.exec('COMMIT'); db.close() }, Number(holdMs))
`

async function writeFromAnotherProcess(path: string, holdMs: number): Promise<{ finished: Promise<unknown> }> {
  const sqlite = createRequire(import.meta.url).resolve('better-sqlite3')
  const child = spawn(process.execPath, ['-e', HOLD_WRITE_LOCK, sqlite, path, String(holdMs)], {
    stdio: ['ignore', 'pipe', 'inherit'],
  })
  const finished = once(child, 'exit')
  await once(child.stdout, 'data')
  return { finished }
}

async function openServer(directory: string, cdcRetention: number, options: ServerOptions = {}) {
  const served = await serve(directory, cdcRetention, options)
  const client = await served.connect()
  const subscribed = await client.subscribeDevice({ id: 'notes', tables: ['notes'], deviceId: DEVICE })
  return { served, client, epoch: String(subscribed.epoch) }
}

describe('retention without later application writes', () => {
  it('prunes held changes after an existing device cursor advances beyond them', async () => {
    const directory = scratchDirectory('ack-retention')
    const { served, client } = await openServer(directory, 0)
    await served.db.execute("INSERT INTO notes VALUES (1, 'first'), (2, 'second')")
    await client.waitForEvents('notes', 2)
    const [first, second] = client.eventsFor('notes')
    const ack = (seq: bigint) =>
      client.request({ type: 'ack', id: client.nextId(), deviceId: DEVICE, seq: seq.toString() })
    expect((await ack(first.seq)).type).toBe('result')
    await waitUntil(
      () => serverChangeLog(served.path).length === 1,
      'the first prune to retain only the unacknowledged change',
    )
    expect(serverChangeLog(served.path).map(row => row.seq)).toEqual([second.seq])
    expect((await ack(second.seq)).type).toBe('result')
    expect(deviceCursors(served.path)).toEqual([{ device_id: DEVICE, acked_seq: second.seq }])
    await waitUntil(() => serverChangeLog(served.path).length === 0, 'the acknowledged change to expire')
  })

  it('keeps what a disconnected device has yet to acknowledge through a restart with no subscriber, and prunes the rest', async () => {
    const directory = scratchDirectory('offline-device-retention')
    const first = await openServer(directory, 0)
    await first.served.db.execute("INSERT INTO notes VALUES (1, 'acknowledged')")
    await first.client.waitForEvents('notes', 1)
    const seq = first.client.eventsFor('notes')[0].seq
    expect(
      (await first.client.request({ type: 'ack', id: first.client.nextId(), deviceId: DEVICE, seq: seq.toString() }))
        .type,
    ).toBe('result')
    destroyClients(first.served)
    await first.served.db.execute("INSERT INTO notes VALUES (2, 'missed'), (3, 'missed')")
    await waitUntil(() => serverChangeLog(first.served.path).length === 2, 'the acknowledged change to expire')
    await first.served.server.close()
    await first.served.sirannon.shutdown()

    const reopened = await serve(directory, 0)
    await reopened.db.execute("INSERT INTO notes VALUES (4, 'missed after the restart')")
    await pause(500)
    expect(serverChangeLog(reopened.path).every(row => row.seq > seq)).toBe(true)
    const client = await reopened.connect()
    const resumed = await client.subscribeDevice({
      id: 'notes',
      tables: ['notes'],
      deviceId: DEVICE,
      sinceSeq: seq,
      epoch: first.epoch,
    })
    expect(resumed.resync).not.toBe(true)
    await client.waitForEvents('notes', 3)
    expect(client.eventsFor('notes').map(event => event.row.id)).toEqual([2, 3, 4])
  })

  it('delivers every change without a gap to a device that resumes below the position it had acknowledged', async () => {
    const directory = scratchDirectory('resumed-below-cursor')
    const { served, client, epoch } = await openServer(directory, RESUME_WINDOW_MS, { maxUnacknowledgedChanges: 10 })
    const ack = (from: RawDeviceClient, seq: bigint) =>
      from.request({ type: 'ack', id: from.nextId(), deviceId: DEVICE, seq: seq.toString() })
    const notes = Array.from({ length: 50 }, (_, index) => index + 1)
    for (const id of notes) {
      await served.db.execute('INSERT INTO notes VALUES (?, ?)', [id, `note ${id}`])
      if (id % 10 > 0) continue
      await client.waitForEvents('notes', id)
      expect((await ack(client, client.eventsFor('notes')[id - 1].seq)).type).toBe('result')
    }
    destroyClients(served)

    const restored = await served.connect()
    const resumed = await restored.subscribeDevice({
      id: 'notes',
      tables: ['notes'],
      deviceId: DEVICE,
      sinceSeq: 0n,
      epoch,
    })
    expect(resumed.resync).not.toBe(true)
    await restored.waitForEvents('notes', 10)
    await pause(RESUME_WINDOW_MS + 1_500)
    for (let received = 10; received < notes.length; received += 10) {
      expect((await ack(restored, restored.eventsFor('notes')[received - 1].seq)).type).toBe('result')
      await restored.waitForEvents('notes', received + 10)
    }
    expect(restored.eventsFor('notes').map(event => event.row.id)).toEqual(notes)
  }, 30_000)

  it('keeps a newer server edit when an older device edit arrives after the change log lost the newer one', async () => {
    const directory = scratchDirectory('expired-edit')
    const served = await serve(directory, 0)
    await served.db.execute("INSERT INTO notes VALUES (1, 'original')")
    const madeOffline = encodeHlc(Date.now(), 0, DEVICE)
    await pause(20)
    await served.db.execute("UPDATE notes SET body = 'newer server edit' WHERE id = 1")
    await waitUntil(() => serverChangeLog(served.path).length === 0, 'both server changes to expire')

    const older = deviceChange({
      operation: 'update',
      id: 1,
      hlc: madeOffline,
      oldData: { id: 1, body: 'original' },
      newData: { id: 1, body: 'older device edit' },
    })
    expect((await push(served.base, wireBatch([older]))).status).toBe(200)
    expect(storedNotes(served.path)).toEqual([{ id: 1, body: 'newer server edit' }])
  })

  it('keeps a newer server edit that a job without a server made and pruned while the server was down', async () => {
    const directory = scratchDirectory('edited-by-a-job')
    const served = await serve(directory, HOUR_MS)
    await served.db.execute("INSERT INTO notes VALUES (1, 'original')")
    const madeOffline = encodeHlc(Date.now(), 0, DEVICE)
    await served.server.close()
    await served.sirannon.shutdown()

    const registry = trackedRegistry()
    const job = await openNotesDatabase(registry, served.path, { cdcPollInterval: 5, cdcRetention: 0 })
    await job.execute("UPDATE notes SET body = 'newer server edit' WHERE id = 1")
    await waitUntil(() => serverChangeLog(served.path).length === 0, 'the changes of the job to expire')
    await registry.shutdown()

    const reopened = await serve(directory, HOUR_MS)
    const older = deviceChange({
      operation: 'update',
      id: 1,
      hlc: madeOffline,
      oldData: { id: 1, body: 'original' },
      newData: { id: 1, body: 'older device edit' },
    })
    expect((await push(reopened.base, wireBatch([older]))).status).toBe(200)
    expect(storedNotes(served.path)).toEqual([{ id: 1, body: 'newer server edit' }])
  })

  it.each([
    { file: 'a server has served before', servedBefore: true },
    { file: 'no server has served yet', servedBefore: false },
  ])('keeps the changes of a file that $file when the process stops before its server starts', async ({
    servedBefore,
  }) => {
    const directory = scratchDirectory('stopped-before-serving')
    const window: ServerOptions = { cdcRetentionMs: 24 * HOUR_MS }
    const path = join(directory, `${DATABASE_ID}.db`)
    const registry = trackedRegistry()
    const db = await openNotesDatabase(registry, path)
    if (servedBefore) await serveRegistry(registry, window)
    await db.execute("INSERT INTO notes VALUES (1, 'kept for a day')")
    await registry.shutdown()
    writeAroundSirannon(path, 'UPDATE _sirannon_changes SET changed_at = changed_at - 7200')

    for (let start = 0; start < 2; start++) {
      const stopped = trackedRegistry()
      await openNotesDatabase(stopped, path)
      await stopped.shutdown()
    }
    expect(serverChangeLog(path).map(row => row.row_id)).toEqual(['1'])
  })

  it('keeps the changes of the longer window when that server closes first, and when it has yet to start again', async () => {
    const path = join(scratchDirectory('two-servers'), `${DATABASE_ID}.db`)
    const registry = trackedRegistry()
    const db = await openNotesDatabase(registry, path, { cdcPollInterval: 1 })
    const longer = await serveRegistry(registry, { cdcRetentionMs: 24 * HOUR_MS })
    const shorter = await serveRegistry(registry)
    await db.execute("INSERT INTO notes VALUES (1, 'kept for a day')")
    writeAroundSirannon(path, 'UPDATE _sirannon_changes SET changed_at = changed_at - 7200')
    await longer.server.close()
    await shorter.server.close()
    await registry.shutdown()
    expect(serverChangeLog(path)).toHaveLength(1)

    const restarted = trackedRegistry()
    await openNotesDatabase(restarted, path, { cdcPollInterval: 1 })
    await serveRegistry(restarted)
    await pause(500)
    await restarted.shutdown()
    expect(serverChangeLog(path)).toHaveLength(1)
  })

  it('stores the window of a server that starts while another process writes to the file', async () => {
    const path = join(scratchDirectory('locked-at-start'), `${DATABASE_ID}.db`)
    const registry = trackedRegistry()
    const db = await openNotesDatabase(registry, path)
    await db.execute("INSERT INTO notes VALUES (1, 'kept for a day')")
    const { finished } = await writeFromAnotherProcess(path, 300)
    await serveRegistry(registry, { cdcRetentionMs: 24 * HOUR_MS })
    await finished
    await waitUntil(() => serverMeta(path, 'change_log_server_settings') !== null, 'the settings in the file')
    writeAroundSirannon(path, 'UPDATE _sirannon_changes SET changed_at = changed_at - 7200')

    const job = trackedRegistry()
    await openNotesDatabase(job, path, { cdcPollInterval: 1 })
    await pause(500)
    await job.shutdown()
    expect(serverChangeLog(path)).toHaveLength(1)
  })

  it('prunes a file that only processes without a server open, each for a moment', async () => {
    const path = join(scratchDirectory('never-served'), `${DATABASE_ID}.db`)
    const openForAMoment = async () => {
      const registry = trackedRegistry()
      const db = await openNotesDatabase(registry, path)
      await db.execute("INSERT INTO notes (body) VALUES ('note')")
      await registry.shutdown()
    }
    await openForAMoment()
    writeAroundSirannon(path, 'UPDATE _sirannon_changes SET changed_at = changed_at - 7200')
    await openForAMoment()
    expect(serverChangeLog(path)).toHaveLength(2)
    writeAroundSirannon(
      path,
      "UPDATE _sirannon_meta SET value = CAST(value AS INTEGER) - 3600000 WHERE key = 'change_log_unserved_since'",
    )
    await openForAMoment()
    expect(serverChangeLog(path).map(row => row.row_id)).toEqual(['2', '3'])
  })

  it('prunes expired changes after reopening when the subscriber starts at the end of the log', async () => {
    const directory = scratchDirectory('reopened-retention')
    const first = await openServer(directory, 3_600_000)
    await first.served.db.execute("INSERT INTO notes VALUES (1, 'retained before reopening')")
    await first.client.waitForEvents('notes', 1)
    const seq = first.client.eventsFor('notes')[0].seq
    expect(
      (await first.client.request({ type: 'ack', id: first.client.nextId(), deviceId: DEVICE, seq: seq.toString() }))
        .type,
    ).toBe('result')
    destroyClients(first.served)
    await first.served.server.close()
    await first.served.sirannon.shutdown()
    expect(serverChangeLog(first.served.path).map(row => row.seq)).toEqual([seq])

    const reopened = await openServer(directory, 0)
    await waitUntil(() => serverChangeLog(reopened.served.path).length === 0, 'the retained change to expire')
    expect(reopened.client.eventsFor('notes')).toEqual([])
  })
})
