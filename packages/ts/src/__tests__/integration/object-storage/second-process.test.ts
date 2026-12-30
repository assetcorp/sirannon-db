import { type ChildProcess, fork } from 'node:child_process'
import { existsSync, mkdtempSync, readdirSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import type { Database } from '../../../core/database.js'
import { Sirannon } from '../../../core/sirannon.js'
import type { StorageOptions } from '../../../core/storage/types.js'
import { type FolderPageStore, folderPageStore } from '../../helpers/page-stores.js'
import { binding, codeOf, storedDriver } from './harness.js'
import { FIRST_KEY, noteOf, pathsIn, serverOptions } from './killed-server.js'
import { READER_PROCESS_ENV, type ReaderAnswer, type ReaderCall, type ReaderTally } from './reader-process.js'

const HERE = dirname(fileURLToPath(import.meta.url))
const PACKAGE_ROOT = join(HERE, '..', '..', '..', '..')
const READER_CACHE_BYTES = 1024 * 4096

interface Reader {
  child: ChildProcess
  ask<T>(call: ReaderCall): Promise<T>
}

function nextAnswer(child: ChildProcess): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const onExit = (code: number | null) => reject(new Error(`The reader process exits with code ${code}`))
    child.once('exit', onExit)
    child.once('message', message => {
      child.off('exit', onExit)
      resolve((message as ReaderAnswer).answer)
    })
  })
}

async function startReader(directory: string): Promise<Reader> {
  const child = fork(join(HERE, 'reader-process.ts'), [directory, binding ?? ''], {
    cwd: PACKAGE_ROOT,
    execArgv: ['--import', 'tsx'],
    env: { ...process.env, [READER_PROCESS_ENV]: '1' },
  })
  expect(await nextAnswer(child)).toBe('ready')
  return {
    child,
    ask<T>(call: ReaderCall) {
      const answer = nextAnswer(child)
      child.send(call)
      return answer as Promise<T>
    },
  }
}

describe.skipIf(binding === null)('a second process that reads a stored database', () => {
  let directory = ''
  let owner: Sirannon
  let db: Database
  let store: FolderPageStore
  let newest = 0
  let readers: Reader[] = []

  const addOrders = async (count: number) => {
    await db.transaction(async tx => {
      for (let added = 0; added < count; added++) {
        newest++
        await tx.execute('INSERT INTO orders VALUES (?, ?)', [newest, noteOf(newest)])
      }
      await tx.execute('UPDATE totals SET orders = (SELECT count(*) FROM orders)')
    })
  }

  const expectRightReads = async (reader: Reader) => {
    const tally = await reader.ask<ReaderTally>('tally')
    expect(tally).toMatchObject({ wrong: [], errors: [] })
    expect(tally.reads).toBeGreaterThan(0)
    expect(tally.cachedBytes).toBeLessThanOrEqual(READER_CACHE_BYTES)
  }

  beforeEach(async () => {
    directory = mkdtempSync(join(tmpdir(), 'sirannon-second-process-'))
    readers = []
    newest = 0
    store = await folderPageStore(pathsIn(directory).store)
    owner = new Sirannon({ driver: storedDriver() })
    db = await owner.open('shop', pathsIn(directory).disk, serverOptions(store, FIRST_KEY))
    await db.execute('CREATE TABLE orders (id INTEGER PRIMARY KEY, note TEXT NOT NULL)')
    await db.execute('CREATE TABLE totals (orders INTEGER NOT NULL)')
    await db.execute('INSERT INTO totals VALUES (0)')
    await addOrders(6000)
    await db.uploadToStorage()
  })

  afterEach(async () => {
    for (const { child } of readers) child.kill('SIGKILL')
    store.outage = false
    await owner.shutdown()
    rmSync(directory, { recursive: true, force: true })
  })

  it('returns the commits of the owner through writes, removals, compactions, and the death of a reader', async () => {
    readers = await Promise.all([startReader(directory), startReader(directory)])
    for (let round = 0; round < 40; round++) {
      await addOrders(1 + (round % 30))
      if (round % 8 === 0) await db.clearStorageCache()
      await delay(5)
    }
    for (const reader of readers) {
      expect(await reader.ask('newest')).toBe(newest)
      await expectRightReads(reader)
    }

    await db.transaction(async tx => {
      await tx.execute('DELETE FROM orders WHERE id % 3 = 0 AND id < 6000')
      await tx.execute('UPDATE totals SET orders = (SELECT count(*) FROM orders)')
    })
    for (let round = 0; round < 3; round++) {
      await db.compact()
      await addOrders(20)
      await delay(50)
    }
    for (const reader of readers) await expectRightReads(reader)

    readers[0].child.kill('SIGKILL')
    await addOrders(20)
    await db.uploadToStorage()
    await db.clearStorageCache()
    const [, survivor] = readers
    expect(await survivor.ask('newest')).toBe(newest)

    await addOrders(1)
    store.outage = true
    await db.transaction(async tx => {
      await tx.execute('INSERT INTO orders VALUES (?, ?)', [++newest, noteOf(newest)])
      await tx.execute('UPDATE totals SET orders = orders + 1')
    })
    expect(await survivor.ask('newest')).toBe(newest)
    store.outage = false
    await expectRightReads(survivor)
    expect(await survivor.ask('end')).toBe('ended')
    expect(await db.query('SELECT count(*) AS orders FROM orders')).toEqual(await db.query('SELECT orders FROM totals'))
  }, 90_000)

  it('leaves the pieces of the owner unchanged, and refuses writes, backups, and a wrong name or key', async () => {
    const { disk } = pathsIn(directory)
    await db.clearStorageCache()
    const pieces = await store.piecesOf('shop')
    const reader = await startReader(directory)
    readers = [reader]
    expect(await reader.ask('write')).not.toBe('RESOLVED')
    expect(await reader.ask('local read')).toBe('STORAGE_PAGE_ABSENT')
    expect(await reader.ask('backup')).not.toBe('RESOLVED')
    expect(existsSync(`${disk}-copy`)).toBe(false)
    await expectRightReads(reader)
    expect(await reader.ask('end')).toBe('ended')
    expect(await store.piecesOf('shop')).toEqual(pieces)
    expect(await db.query('SELECT count(*) AS orders FROM orders')).toEqual([{ orders: newest }])

    const second = new Sirannon({ driver: storedDriver() })
    try {
      const options = { ...serverOptions(store, FIRST_KEY), readOnly: true }
      const absent = join(directory, 'absent.db')
      expect(await codeOf(second.open('shop', absent, options))).toBe('STORAGE_UNAVAILABLE')
      expect(existsSync(absent)).toBe(false)
      const storage: StorageOptions = { store, name: 'market' }
      expect(await codeOf(second.open('shop', disk, { ...options, storage }))).toBe('STORAGE_CONFLICT')
      const encryption = { key: () => new Uint8Array(32).fill(1) }
      expect(await codeOf(second.open('shop', disk, { ...options, encryption }))).not.toBe('RESOLVED')
    } finally {
      await second.shutdown()
    }
    expect(readdirSync(directory).filter(file => file.includes('-reads-'))).toEqual([])
  }, 90_000)
})
