import { afterEach, expect, it } from 'vitest'
import { SirannonClient } from '../../../client/index.js'
import { DATABASE_ID, eventually, openDevice, releaseDeviceSync, startSyncServer, track } from './harness.js'

afterEach(releaseDeviceSync)

it('resumes from a completed snapshot after the server prunes its last change', async () => {
  const server = await startSyncServer({
    database: { cdcRetention: 100, cdcPollInterval: 5 },
    options: { acceptSql: true },
  })
  const client = new SirannonClient(server.url)
  track(() => client.close())
  const notes = client.database(DATABASE_ID).on('notes')
  const observed: bigint[] = []
  await notes.subscribe(event => observed.push(event.seq))

  const device = await openDevice(server.url)
  const completedCopies: boolean[] = []
  const controller = device.sync({ autoResync: false, onSnapshotComplete: outcome => completedCopies.push(outcome.ok) })
  await controller.start()
  await controller.downloadSnapshot()
  await device.db.execute("INSERT INTO notes VALUES (1, 'device edit')")
  controller.triggerPush()
  await eventually(async () => observed.length === 1 && (await controller.status()).pushCaughtUp, 'the committed edit')
  expect(observed).toEqual([1n])

  await eventually(async () => {
    let pruned = false
    const subscription = await notes.subscribe(() => {}, {
      sinceSeq: 0n,
      onReset: () => {
        pruned = true
      },
    })
    subscription.unsubscribe()
    return pruned
  }, 'the change to expire from the public feed')

  await controller.stop()
  await controller.start()
  expect((await controller.status()).resyncRequired).toBe(true)
  await controller.downloadSnapshot()
  expect(completedCopies).toEqual([true, true])
  expect(await device.db.query('SELECT id, body FROM notes')).toEqual([{ id: 1, body: 'device edit' }])
  expect(await controller.status()).toMatchObject({ lastPulledSeq: 1n, resyncRequired: false })
})
