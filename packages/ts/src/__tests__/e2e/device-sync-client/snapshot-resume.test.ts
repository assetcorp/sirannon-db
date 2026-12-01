import { afterEach, expect, it } from 'vitest'
import { type RemoteSubscriptionBuilder, SirannonClient } from '../../../client/index.js'
import { DATABASE_ID, eventually, openDevice, releaseDeviceSync, startSyncServer, track } from './harness.js'

afterEach(releaseDeviceSync)

async function openObservedServer() {
  const server = await startSyncServer({
    database: { cdcRetention: 100, cdcPollInterval: 5 },
    options: { acceptSql: true },
  })
  const client = new SirannonClient(server.url)
  track(() => client.close())
  const notes = client.database(DATABASE_ID).on('notes')
  const observed: bigint[] = []
  await notes.subscribe(event => observed.push(event.seq))
  return { server, client, notes, observed }
}

async function waitForPruning(notes: RemoteSubscriptionBuilder, sinceSeq: bigint): Promise<void> {
  await eventually(async () => {
    let pruned = false
    const subscription = await notes.subscribe(() => {}, {
      sinceSeq,
      onReset: () => {
        pruned = true
      },
    })
    subscription.unsubscribe()
    return pruned
  }, 'the change to expire from the public feed')
}

it('resumes from a completed snapshot after the server prunes its last change', async () => {
  const { server, notes, observed } = await openObservedServer()
  const device = await openDevice(server.url)
  const completedCopies: boolean[] = []
  const controller = device.sync({ autoResync: false, onSnapshotComplete: outcome => completedCopies.push(outcome.ok) })
  await controller.start()
  await controller.downloadSnapshot()
  await device.db.execute("INSERT INTO notes VALUES (1, 'device edit')")
  controller.triggerPush()
  await eventually(async () => observed.length === 1 && (await controller.status()).pushCaughtUp, 'the committed edit')
  expect(observed).toEqual([1n])

  await waitForPruning(notes, 0n)

  await controller.stop()
  await controller.start()
  expect((await controller.status()).resyncRequired).toBe(true)
  await controller.downloadSnapshot()
  expect(completedCopies).toEqual([true, true])
  expect(await device.db.query('SELECT id, body FROM notes')).toEqual([{ id: 1, body: 'device edit' }])
  expect(await controller.status()).toMatchObject({ lastPulledSeq: 1n, resyncRequired: false })
})

it('recovers the rows that an offline device missed before the server reopened a fully pruned log', async () => {
  const { server, client, notes, observed } = await openObservedServer()
  const device = await openDevice(server.url)
  const controller = device.sync({ autoResync: false })
  await controller.start()
  await controller.downloadSnapshot()
  await controller.stop()

  await server.db.executeBatch('INSERT INTO notes VALUES (?, ?)', [
    [1, 'first'],
    [2, 'second'],
  ])
  await eventually(() => observed.length === 2, 'both committed changes')
  expect(observed).toEqual([1n, 2n])
  await waitForPruning(notes, 1n)
  client.close()
  await server.stop()
  await server.sirannon.close(DATABASE_ID)
  const reopened = await server.sirannon.open(DATABASE_ID, server.path)
  await server.start()

  await controller.start()
  expect((await controller.status()).resyncRequired).toBe(true)
  await controller.downloadSnapshot()
  expect(await controller.status()).toMatchObject({ lastPulledSeq: 2n, resyncRequired: false })
  await reopened.execute("INSERT INTO notes VALUES (3, 'after reopen')")
  await eventually(async () => (await controller.status()).lastPulledSeq === 3n, 'the next live change')
  expect(await device.db.query('SELECT id, body FROM notes ORDER BY id')).toEqual([
    { id: 1, body: 'first' },
    { id: 2, body: 'second' },
    { id: 3, body: 'after reopen' },
  ])
})
