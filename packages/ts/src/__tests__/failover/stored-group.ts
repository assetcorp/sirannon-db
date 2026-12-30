import { randomBytes, randomUUID } from 'node:crypto'
import { readdir, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import type { StorageOptions } from '../../core/storage/types.js'
import type { DatabaseOptions, QueryOptions } from '../../core/types.js'
import { betterSqlite3 } from '../../drivers/better-sqlite3/index.js'
import { readFromPieces } from '../helpers/independent-piece-reader.js'
import type { MemoryPageStore } from '../helpers/page-stores.js'
import { builtSirannonSqliteBindingPath } from '../helpers/sirannon-sqlite.js'
import { ids, pageCluster } from './page-cluster.js'

export const GROUP = 'invoices'
export const EVERY_NOTE = 'SELECT id, note FROM notes ORDER BY id'
const ROWS_IN_ONE_WRITE = 500

export interface NoteRow {
  id: number
  note: string
}

export class ExpectedNotes {
  readonly notes = new Map<number, string>()
  private nextId = 1

  next(count: number): NoteRow[] {
    return Array.from({ length: count }, () => ({ id: this.nextId++, note: randomBytes(150).toString('hex') }))
  }

  keep(rows: readonly NoteRow[]): void {
    for (const { id, note } of rows) this.notes.set(id, note)
  }

  check(rows: readonly NoteRow[]): true {
    const wrong = rows.find(({ id, note }) => this.notes.get(Number(id)) !== note)
    if (wrong) throw new Error(`Row ${wrong.id} differs`)
    if (rows.length !== this.notes.size) throw new Error(`Found ${rows.length} rows, expected ${this.notes.size}`)
    return true
  }

  checkStore(store: MemoryPageStore, name: string, key: Uint8Array): true {
    return this.check(readFromPieces<NoteRow>(store.piecesOf(name), key, EVERY_NOTE))
  }
}

export async function eventually(what: string, check: () => unknown, limitMs = 40_000): Promise<void> {
  const end = Date.now() + limitMs
  let last: unknown
  while (Date.now() < end) {
    try {
      last = await check()
      if (last) return
    } catch (err) {
      last = err
    }
    await delay(50)
  }
  throw new Error(`Timed out: ${what}`, { cause: last })
}

export function storedGroupDriver() {
  return betterSqlite3({
    objectStorage: true,
    encryption: true,
    sqliteBindingPath: builtSirannonSqliteBindingPath() ?? undefined,
  })
}

export function storedGroup(
  hosts: string[],
  directory: string,
  storageOf: (i: number) => { store: MemoryPageStore } & Partial<StorageOptions>,
) {
  const key = randomBytes(32)
  const cluster = pageCluster(hosts, randomUUID(), GROUP, directory, key)
  cluster.drivers.fill(storedGroupDriver())
  const { engines, registries } = cluster
  const live = new Set<number>()
  const expected = new ExpectedNotes()

  const storage = (i: number) => ({
    name: GROUP,
    cacheBytes: 1024 * 1024,
    uploadIntervalMs: 200,
    ...storageOf(i),
  })

  async function open(i: number, options: DatabaseOptions = { storage: storage(i) }, level?: 5 | 6 | 7): Promise<void> {
    await cluster.openNode(i, level, undefined, options)
    live.add(i)
  }

  async function stop(i: number): Promise<void> {
    live.delete(i)
    await cluster.stop(i)
  }

  async function stopAll(): Promise<void> {
    for (const i of [...live].sort((a, b) => b - a)) await stop(i)
  }

  async function loseDisk(i: number): Promise<void> {
    for (const file of await readdir(directory)) {
      if (file.startsWith(`${ids[i]}.db`)) await rm(join(directory, file), { recursive: true })
    }
  }

  function databaseOf(i: number) {
    const db = registries[i]?.get(GROUP)
    if (!db) throw new Error(`${ids[i]} has no open database`)
    return db
  }

  const primary = () => [...live].find(i => engines[i].status().health.canWrite)

  async function onPrimary(what: string, work: (i: number) => Promise<unknown>): Promise<void> {
    await eventually(what, async () => {
      const at = primary()
      if (at === undefined) return false
      await work(at)
      return true
    })
  }

  async function add(count: number, options?: QueryOptions): Promise<void> {
    for (let left = count; left > 0; left -= ROWS_IN_ONE_WRITE) {
      const rows = expected.next(Math.min(left, ROWS_IN_ONE_WRITE))
      const values = rows.map(() => '(?, ?)').join(', ')
      const parameters = rows.flatMap(({ id, note }) => [id, note])
      await onPrimary(`the write of row ${rows[0].id}`, i =>
        engines[i].execute(`INSERT OR REPLACE INTO notes VALUES ${values}`, parameters, options),
      )
      expected.keep(rows)
    }
  }

  async function removeThrough(id: number): Promise<void> {
    await onPrimary(`the deletes through row ${id}`, i => engines[i].execute('DELETE FROM notes WHERE id <= ?', [id]))
    for (const known of expected.notes.keys()) if (known <= id) expected.notes.delete(known)
  }

  const createNotes = () =>
    onPrimary('the new table', i =>
      engines[i].execute('CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY, note TEXT NOT NULL)'),
    )

  async function expectOnEveryNode(what: string): Promise<void> {
    for (const i of live) {
      await eventually(`${ids[i]} has ${what}`, async () =>
        expected.check(await databaseOf(i).query<NoteRow>(EVERY_NOTE)),
      )
    }
  }

  async function expectInStore(what: string): Promise<void> {
    await eventually(`every node uploads ${what}`, () =>
      [...live].every(i => {
        const status = databaseOf(i).storageStatus()
        return status?.state === 'active' && status.pendingBytes === 0
      }),
    )
    for (const i of live) {
      const { store, name } = storage(i)
      await eventually(`the store has ${what} under ${name}`, () => expected.checkStore(store, name, key))
    }
  }

  async function readFromStore(what: string): Promise<void> {
    for (const i of live) await databaseOf(i).clearStorageCache()
    await expectOnEveryNode(what)
  }

  const expectInSync = (count = ids.length) =>
    eventually(`${count} nodes are in sync`, () => {
      const at = primary()
      return at !== undefined && engines[at].status().coordinator?.inSyncNodeIds.length === count
    })

  async function expectSoundFiles(): Promise<void> {
    for (const i of live) {
      const [check] = await databaseOf(i).query<{ integrity_check: string }>('PRAGMA integrity_check')
      if (check?.integrity_check !== 'ok') throw new Error(`${ids[i]}: ${check?.integrity_check}`)
    }
  }

  async function whileWriting(work: () => Promise<unknown>): Promise<number> {
    let writing = true
    let writes = 0
    const loop = (async () => {
      while (writing) {
        await add(3)
        writes++
        await delay(5)
      }
    })()
    try {
      await Promise.race([work(), loop.then(() => Promise.reject(new Error('The writes end early')))])
    } finally {
      writing = false
      await loop
    }
    return writes
  }

  return {
    ...cluster,
    key,
    expected,
    live,
    storage,
    open,
    stop,
    stopAll,
    loseDisk,
    databaseOf,
    primary,
    onPrimary,
    add,
    removeThrough,
    createNotes,
    expectOnEveryNode,
    expectInStore,
    readFromStore,
    expectInSync,
    expectSoundFiles,
    whileWriting,
  }
}

export type StoredGroup = ReturnType<typeof storedGroup>
