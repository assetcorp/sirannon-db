import { setImmediate as nextTurn } from 'node:timers/promises'
import type { Database } from '../../../core/database.js'
import { Sirannon } from '../../../core/sirannon.js'
import { betterSqlite3 } from '../../../drivers/better-sqlite3/index.js'
import { folderPageStore } from '../../helpers/page-stores.js'
import { FIRST_KEY, noteOf, pathsIn, serverOptions } from './killed-server.js'

export const READER_PROCESS_ENV = 'SIRANNON_READER_PROCESS'

export type ReaderCall = 'tally' | 'newest' | 'write' | 'local read' | 'backup' | 'end'

export interface ReaderTally {
  reads: number
  wrong: unknown[]
  errors: string[]
  cachedBytes: number
}

export interface ReaderAnswer {
  call: ReaderCall
  answer: unknown
}

interface Snapshot {
  total: number
  orders: number
  newest: number
}

async function readSnapshot(db: Database, tally: ReaderTally, least: number): Promise<number> {
  const [snapshot] = await db.query<Snapshot>(
    'SELECT (SELECT orders FROM totals) AS total, count(*) AS orders, max(id) AS newest FROM orders',
  )
  if (snapshot.total !== snapshot.orders || snapshot.newest < least) tally.wrong.push({ ...snapshot, least })
  const from = Math.floor(Math.random() * snapshot.newest)
  const rows = await db.query<{ id: number; note: string }>(
    'SELECT id, note FROM orders WHERE id BETWEEN ? AND ? ORDER BY id',
    [from, from + 300],
  )
  tally.wrong.push(...rows.filter(({ id, note }) => note !== noteOf(id)))
  tally.reads++
  return snapshot.newest
}

async function serveReads(directory: string, binding: string): Promise<void> {
  const { disk, store } = pathsIn(directory)
  const registry = new Sirannon({
    driver: betterSqlite3({ objectStorage: true, encryption: true, sqliteBindingPath: binding }),
  })
  const db = await registry.open('shop', disk, {
    ...serverOptions(await folderPageStore(store), FIRST_KEY),
    readOnly: true,
    readPoolSize: 2,
  })
  let tally: ReaderTally = { reads: 0, wrong: [], errors: [], cachedBytes: 0 }
  let reading = true
  const requests: (() => Promise<void>)[] = []
  const loop = (async () => {
    let newest = 0
    while (reading) {
      await requests.shift()?.()
      try {
        newest = await readSnapshot(db, tally, newest)
        tally.cachedBytes = Math.max(tally.cachedBytes, db.storageStatus()?.cachedBytes ?? 0)
      } catch (err) {
        tally.errors.push(String((err as { code?: unknown }).code))
      }
      await nextTurn()
    }
  })()
  const codeOf = (work: Promise<unknown>) =>
    work.then(
      () => 'RESOLVED',
      err => String((err as { code?: unknown }).code),
    )
  const answerTo = async (call: ReaderCall): Promise<unknown> => {
    if (call === 'write') return codeOf(db.execute('DELETE FROM orders'))
    if (call === 'backup') return codeOf(db.backup(`${disk}-copy`))
    if (call === 'local read') {
      await db.clearStorageCache()
      return codeOf(db.query('SELECT count(note) FROM orders', [], { localPagesOnly: true }))
    }
    if (call === 'tally') {
      const taken = tally
      tally = { reads: 0, wrong: [], errors: [], cachedBytes: 0 }
      return taken
    }
    if (call === 'newest') return (await db.query<Snapshot>('SELECT max(id) AS newest FROM orders'))[0].newest
    reading = false
    return 'ended'
  }
  process.on('message', (call: ReaderCall) => {
    requests.push(async () => {
      const answer = await answerTo(call).catch(String)
      process.send?.({ call, answer } satisfies ReaderAnswer)
    })
  })
  process.send?.({ call: 'newest', answer: 'ready' } satisfies ReaderAnswer)
  await loop
  await registry.shutdown()
  process.disconnect?.()
}

const [directory, binding] = process.argv.slice(2)
if (process.env[READER_PROCESS_ENV] === '1' && directory && binding) await serveReads(directory, binding)
