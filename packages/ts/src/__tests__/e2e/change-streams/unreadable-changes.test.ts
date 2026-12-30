import { afterEach, expect, it } from 'vitest'
import {
  highestSeq,
  releaseChangeStreams,
  type ServedDatabase,
  serveDatabase,
  WireSocket,
  waitFor,
  writeFile,
} from './harness.js'

const DEVICE_ID = 'c0ffee00c0ffee00c0ffee00c0ffee00'

afterEach(releaseChangeStreams)

async function serveDocs(): Promise<ServedDatabase> {
  const served = await serveDatabase({
    label: 'unreadable-changes',
    databaseId: 'docs',
    schema: ['CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)'],
    server: { acceptDeviceSync: true, authenticate: () => ({}) },
  })
  await served.db.watch('docs')
  return served
}

function plantUnreadableChange(path: string): bigint {
  writeFile(
    path,
    `INSERT INTO _sirannon_changes (table_name, operation, row_id, new_data) VALUES ('docs', 'INSERT', '9', '{"id":9,')`,
  )
  return highestSeq(path)
}

it.each([
  ['a subscriber', { table: 'docs' }],
  ['a device', { tables: ['docs'], deviceId: DEVICE_ID }],
  ['a device with a staged stream', { tables: ['docs'], deviceId: DEVICE_ID, stagedStream: true }],
])('closes the connection of %s once, and answers its resume with one resync', async (_, target) => {
  const { served, db, path } = await serveDocs()
  const url = `${served.wsBase}/db/docs`
  const subscribe = { id: 'feed', type: 'subscribe', ...target }
  const live = await WireSocket.open(url)
  const { epoch, seq: start } = await live.request(subscribe)
  await db.execute("INSERT INTO docs VALUES (1, 'before')")
  await live.waitForEvents('feed', 1)

  const unreadable = plantUnreadableChange(path)
  expect((await live.closed).code).toBe(1011)
  expect(live.events('feed').map(event => event.row.id)).toEqual([1])

  const resumed = await WireSocket.open(url)
  await resumed.request({ ...subscribe, sinceSeq: start, epoch })
  await waitFor(() => resumed.of('feed', 'subscribed').some(answer => answer.resync), 'the resync')
  await db.execute("INSERT INTO docs VALUES (2, 'after')")
  const resync = resumed.of('feed', 'subscribed').filter(answer => answer.resync)
  expect(resync.map(answer => answer.seq)).toEqual([unreadable.toString()])

  const current = await WireSocket.open(url)
  const { resync: resyncsAgain } = await current.request({ ...subscribe, sinceSeq: resync[0].seq, epoch })
  await db.execute("INSERT INTO docs VALUES (3, 'later')")
  const received = await current.waitForEvents('feed', 2)
  expect([resyncsAgain ?? false, received.map(event => event.row.id)]).toEqual([false, [2, 3]])
  expect([resumed.isOpen, resumed.of('feed', 'subscribed').filter(answer => answer.resync).length]).toEqual([true, 1])
})
