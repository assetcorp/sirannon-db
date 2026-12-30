import { randomBytes } from 'node:crypto'
import { mkdtempSync, readdirSync, readFileSync, rmSync, statSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setImmediate as nextTurn } from 'node:timers/promises'
import { afterEach, beforeEach, expect } from 'vitest'
import type { Database } from '../../../core/database.js'
import { Sirannon } from '../../../core/sirannon.js'
import type { StorageOptions } from '../../../core/storage/types.js'
import type { DatabaseOptions, SirannonOptions } from '../../../core/types.js'
import { betterSqlite3 } from '../../../drivers/better-sqlite3/index.js'
import { readFromPieces } from '../../helpers/independent-piece-reader.js'
import { type MemoryPageStore, memoryPageStore, type Pieces } from '../../helpers/page-stores.js'
import { builtSirannonSqliteBindingPath } from '../../helpers/sirannon-sqlite.js'

export const MIB = 1024 * 1024
const SMALL_CACHE_BYTES = process.platform === 'win32' ? 4 * MIB : MIB
export const EVERY_ORDER = 'SELECT id, note FROM orders ORDER BY id'
export const binding = builtSirannonSqliteBindingPath()

export function storedDriver() {
  return betterSqlite3({
    objectStorage: true,
    encryption: true,
    executionTimeouts: true,
    sqliteBindingPath: binding ?? undefined,
  })
}

export interface OrderRow {
  id: number
  note: string
}

export class ExpectedOrders {
  readonly notes = new Map<number, string>()
  private nextId = 1

  async create(db: Database): Promise<void> {
    await db.execute('CREATE TABLE orders (id INTEGER PRIMARY KEY, note TEXT NOT NULL)')
    await db.execute('CREATE INDEX orders_by_note ON orders (note)')
  }

  async add(db: Database, count: number, noteBytes = 200): Promise<number[]> {
    const rows = Array.from({ length: count }, () => ({
      id: this.nextId++,
      note: `confidential-${randomBytes(noteBytes).toString('hex')}`,
    }))
    await db.transaction(async tx => {
      for (const { id, note } of rows) await tx.execute('INSERT INTO orders (id, note) VALUES (?, ?)', [id, note])
    })
    for (const { id, note } of rows) this.notes.set(id, note)
    return rows.map(({ id }) => id)
  }

  async remove(db: Database, id: number): Promise<void> {
    await db.execute('DELETE FROM orders WHERE id = ?', [id])
    this.notes.delete(id)
  }

  get rows(): OrderRow[] {
    return [...this.notes].map(([id, note]) => ({ id, note })).sort((a, b) => a.id - b.id)
  }

  expectSameAs(rows: readonly OrderRow[]): void {
    expect(rows.length).toBe(this.notes.size)
    const wrong = rows.filter(({ id, note }) => this.notes.get(Number(id)) !== note)
    expect(wrong).toEqual([])
  }

  async expectIn(db: Database): Promise<void> {
    this.expectSameAs(await db.query<OrderRow>(EVERY_ORDER))
    expect(await db.query('PRAGMA integrity_check')).toEqual([{ integrity_check: 'ok' }])
  }

  expectInStore(pieces: Pieces, key: Uint8Array | null): void {
    this.expectSameAs(readFromPieces<OrderRow>(pieces, key, EVERY_ORDER))
    expect(readFromPieces(pieces, key, 'PRAGMA integrity_check')).toEqual([{ integrity_check: 'ok' }])
  }
}

export interface StoredScene {
  readonly store: MemoryPageStore
  readonly directory: string
  registry(options?: Partial<SirannonOptions>): Sirannon
  options(key?: Uint8Array | null, storage?: Partial<StorageOptions>): DatabaseOptions
  emptyDisk(): string
}

export function storedScene(): StoredScene {
  let directory = ''
  let store = memoryPageStore()
  let disks = 0
  const registries: Sirannon[] = []

  beforeEach(() => {
    directory = mkdtempSync(join(tmpdir(), 'sirannon-object-storage-'))
    store = memoryPageStore()
  })

  afterEach(async () => {
    store.outage = false
    store.beforeCall = null
    await Promise.all(registries.splice(0).map(registry => registry.shutdown()))
    rmSync(directory, { recursive: true, force: true })
  })

  return {
    get store() {
      return store
    },
    get directory() {
      return directory
    },
    registry(options) {
      const registry = new Sirannon({ driver: storedDriver(), ...options })
      registries.push(registry)
      return registry
    },
    options(key = null, storage = {}) {
      return {
        connectionSettings: { cacheSizeKiB: 64 },
        ...(key !== null && { encryption: { key: () => Uint8Array.from(key) } }),
        storage: { store, name: 'shop', cacheBytes: SMALL_CACHE_BYTES, uploadIntervalMs: 50, ...storage },
      }
    },
    emptyDisk() {
      return join(mkdtempSync(join(directory, `disk-${disks++}-`)), 'shop.db')
    },
  }
}

export async function codeOf(work: Promise<unknown>): Promise<string> {
  return work.then(
    () => 'RESOLVED',
    err => String((err as { code?: unknown }).code),
  )
}

export function diskBytes(path: string): number {
  const { blocks } = statSync(path)
  return blocks * 512
}

export function filesHoldingBytes(directory: string, text: string): string[] {
  return readdirSync(directory, { recursive: true, withFileTypes: true })
    .filter(entry => entry.isFile())
    .map(entry => join(entry.parentPath, entry.name))
    .filter(path => readFileSync(path).includes(text))
}

export async function whileWriting<T>(
  db: Database,
  orders: ExpectedOrders,
  work: () => Promise<T>,
): Promise<{ result: T; writes: number }> {
  let writing = true
  let writes = 0
  const loop = (async () => {
    while (writing) {
      const ids = await orders.add(db, 3)
      if (writes % 3 === 0) await orders.remove(db, ids[0])
      writes++
      await nextTurn()
    }
  })()
  try {
    const result = await Promise.race([work(), loop.then(() => Promise.reject(new Error('The writes stop early')))])
    return { result, writes }
  } finally {
    writing = false
    await loop
  }
}
