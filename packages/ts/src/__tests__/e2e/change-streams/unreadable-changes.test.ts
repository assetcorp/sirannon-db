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
const INSERT_MORE_ROWS_THAN_ONE_READ = `WITH RECURSIVE ids(id) AS (SELECT 1001 UNION ALL SELECT id + 1 FROM ids WHERE id < 2200)
  INSERT INTO docs SELECT id, 'one transaction' FROM ids`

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

function resyncsOn(socket: WireSocket): unknown[] {
  return socket
    .of('feed', 'subscribed')
    .filter(answer => answer.resync)
    .map(answer => answer.seq)
}

function rowsAfterResync(socket: WireSocket): unknown[] {
  const messages = socket.of('feed')
  return messages
    .slice(messages.findIndex(message => message.resync))
    .flatMap(message => message.events ?? (message.event === undefined ? [] : [message.event]))
    .map(event => event.row.id)
}

it.each([
  ['a subscriber', { table: 'docs' }],
  ['a device', { tables: ['docs'], deviceId: DEVICE_ID }],
  ['a device with a staged stream', { tables: ['docs'], deviceId: DEVICE_ID, stagedStream: true }],
])('closes the connection of %s once, answers its resume with one resync, and then sends only later changes', async (_, target) => {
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

  const resumeAfter = async (sinceSeq: unknown) => {
    const socket = await WireSocket.open(url)
    await socket.request({ ...subscribe, sinceSeq, epoch })
    await waitFor(() => resyncsOn(socket).length > 0, 'the resync')
    return socket
  }
  const resumed = await resumeAfter(start)
  await db.execute("INSERT INTO docs VALUES (2, 'after')")
  expect(resyncsOn(resumed)).toEqual([unreadable.toString()])

  const current = await WireSocket.open(url)
  const { resync: resyncsAgain } = await current.request({ ...subscribe, sinceSeq: unreadable.toString(), epoch })
  await db.execute("INSERT INTO docs VALUES (3, 'later')")
  const received = await current.waitForEvents('feed', 2)
  expect([resyncsAgain ?? false, received.map(event => event.row.id)]).toEqual([false, [2, 3]])
  await waitFor(() => rowsAfterResync(resumed).length === 2, 'the later rows')
  expect([resumed.isOpen, resyncsOn(resumed), rowsAfterResync(resumed)]).toEqual([
    true,
    [unreadable.toString()],
    [2, 3],
  ])
  for (const socket of [resumed, current]) socket.close()
  await Promise.all([resumed.closed, current.closed])

  await db.execute(INSERT_MORE_ROWS_THAN_ONE_READ)
  const secondUnreadable = plantUnreadableChange(path)
  const partlyReplayed = await resumeAfter(unreadable.toString())
  expect(partlyReplayed.events('feed').length).toBeGreaterThan(2)
  for (const id of [4, 5]) await db.execute("INSERT INTO docs VALUES (?, 'latest')", [id])
  await waitFor(() => rowsAfterResync(partlyReplayed).includes(5), 'the latest rows')
  expect([resyncsOn(partlyReplayed), rowsAfterResync(partlyReplayed)]).toEqual([[secondUnreadable.toString()], [4, 5]])
})
