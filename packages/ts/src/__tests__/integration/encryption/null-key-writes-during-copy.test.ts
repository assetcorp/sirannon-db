import { randomBytes } from 'node:crypto'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import type { Database } from '../../../core/database.js'
import { Sirannon } from '../../../core/sirannon.js'
import { betterSqlite3 } from '../../../drivers/better-sqlite3/index.js'
import { readWithIndependentAegis } from '../../helpers/independent-aegis.js'
import { builtSirannonSqliteBindingPath } from '../../helpers/sirannon-sqlite.js'

const binding = builtSirannonSqliteBindingPath()
const SEEDED_NOTES = 20_000
const SEEDED_BODY_PADDING = 'x'.repeat(120)
const WRITES_PER_BURST = 6
const ORDERS_PER_RESTOCK = 1_000
const NOTES_TABLE = 'CREATE TABLE notes (title TEXT PRIMARY KEY, body TEXT NOT NULL)'
const NOTES_TABLE_WITH_ROWID_COLUMN = 'CREATE TABLE notes (title TEXT PRIMARY KEY, body TEXT NOT NULL, _rowid_ TEXT)'

interface StoredRow {
  rowid: number
  title: string | null
  body: string
}

interface StoredPair {
  rowid: number
  a: string | null
  b: number | null
  body: string
}

class CommittedRows {
  readonly notes = new Map<number, StoredRow>()
  readonly pairs = new Map<number, StoredPair>()
  readonly orders = new Map<number, string>()
  private serial = 0
  private queue: Promise<void> = Promise.resolve()

  constructor(private readonly db: Database) {}

  async seed(notesTable: string): Promise<void> {
    await this.db.execute(notesTable)
    await this.db.execute('CREATE TABLE pairs (a TEXT, b INTEGER, body TEXT NOT NULL, PRIMARY KEY (a, b))')
    await this.db.execute('CREATE TABLE orders (id INTEGER PRIMARY KEY, item TEXT NOT NULL)')
    await this.db.transaction(async tx => {
      for (let n = 0; n < SEEDED_NOTES; n++) {
        const title = n % 4 === 0 ? null : `seeded-${n}`
        const body = `seeded-body-${n}-${SEEDED_BODY_PADDING}`
        const result = await tx.execute('INSERT INTO notes (title, body) VALUES (?, ?)', [title, body])
        this.notes.set(Number(result.lastInsertRowId), { rowid: Number(result.lastInsertRowId), title, body })
      }
    })
    for (let n = 0; n < WRITES_PER_BURST * 4; n++) await this.burst()
  }

  burst(): Promise<void> {
    return this.enqueue(() => this.writeBurst())
  }

  restockOrders(): Promise<void> {
    return this.enqueue(() => this.writeRestock())
  }

  private enqueue(write: () => Promise<void>): Promise<void> {
    const next = this.queue.then(write)
    this.queue = next.catch(() => undefined)
    return next
  }

  private async writeRestock(): Promise<void> {
    const inserted: number[] = []
    await this.db.transaction(async tx => {
      for (let n = 0; n < ORDERS_PER_RESTOCK; n++) {
        const result = await tx.execute('INSERT INTO orders (item) VALUES (?)', [`restock-${n}`])
        inserted.push(Number(result.lastInsertRowId))
      }
    })
    await this.db.transaction(async tx => {
      for (const rowid of inserted)
        await tx.execute('UPDATE orders SET item = ? WHERE id = ?', [`shelved-${rowid}`, rowid])
    })
    for (const rowid of inserted) this.orders.set(rowid, `shelved-${rowid}`)
  }

  private async writeBurst(): Promise<void> {
    const n = this.serial++
    await this.insertNote(null, `null-title-${n}`)
    await this.insertNote(`titled-${n}`, `titled-body-${n}`)
    await this.insertPair(null, n, `null-a-${n}`)
    await this.insertPair(`a-${n}`, null, `null-b-${n}`)
    const order = await this.db.execute('INSERT INTO orders (item) VALUES (?)', [`order-${n}`])
    this.orders.set(Number(order.lastInsertRowId), `order-${n}`)
    await this.changeNullTitledNote(n)
  }

  private async insertNote(title: string | null, body: string): Promise<void> {
    const result = await this.db.execute('INSERT INTO notes (title, body) VALUES (?, ?)', [title, body])
    const rowid = Number(result.lastInsertRowId)
    this.notes.set(rowid, { rowid, title, body })
  }

  private async insertPair(a: string | null, b: number | null, body: string): Promise<void> {
    const result = await this.db.execute('INSERT INTO pairs (a, b, body) VALUES (?, ?, ?)', [a, b, body])
    const rowid = Number(result.lastInsertRowId)
    this.pairs.set(rowid, { rowid, a, b, body })
  }

  private async changeNullTitledNote(n: number): Promise<void> {
    const candidates = [...this.notes.values()].filter(row => row.title === null)
    const updated = candidates[(n * 7) % candidates.length]
    const deleted = candidates[(n * 13 + 1) % candidates.length]
    if (updated === undefined || deleted === undefined || updated.rowid === deleted.rowid) return
    const body = `updated-${n}`
    await this.db.execute('UPDATE notes SET body = ? WHERE rowid = ?', [body, updated.rowid])
    this.notes.set(updated.rowid, { ...updated, body })
    await this.db.execute('DELETE FROM notes WHERE rowid = ?', [deleted.rowid])
    this.notes.delete(deleted.rowid)
  }
}

async function writeUntilSettled(committed: CommittedRows, operation: Promise<unknown>): Promise<number> {
  let settled = false
  const watched = operation.then(
    () => {
      settled = true
    },
    () => {
      settled = true
    },
  )
  let bursts = 0
  while (!settled) {
    await committed.burst()
    bursts++
    await new Promise(resolve => setImmediate(resolve))
  }
  await watched
  return bursts
}

function byRowid<T extends { rowid: number }>(rows: Iterable<T>): T[] {
  return [...rows].sort((left, right) => left.rowid - right.rowid)
}

function expectFileHolds(path: string, key: Uint8Array | null, committed: CommittedRows): void {
  const notes = readWithIndependentAegis<StoredRow>(path, key, 'SELECT rowid AS rowid, title, body FROM notes')
  const pairs = readWithIndependentAegis<StoredPair>(path, key, 'SELECT rowid AS rowid, a, b, body FROM pairs')
  const orders = readWithIndependentAegis<{ id: number; item: string }>(path, key, 'SELECT id, item FROM orders')
  expect(byRowid(notes)).toEqual(byRowid(committed.notes.values()))
  expect(byRowid(pairs)).toEqual(byRowid(committed.pairs.values()))
  const storedOrders = orders.map(row => ({ rowid: row.id, item: row.item }))
  const committedOrders = [...committed.orders.entries()].map(([rowid, item]) => ({ rowid, item }))
  expect(byRowid(storedOrders)).toEqual(byRowid(committedOrders))
}

describe.skipIf(binding === null)('rows whose primary key holds NULL across a file replacement', () => {
  let dir: string
  let sirannon: Sirannon | null = null

  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), 'sirannon-null-key-copy-'))
  })

  afterEach(async () => {
    await sirannon?.shutdown()
    sirannon = null
    rmSync(dir, { recursive: true, force: true })
  })

  it.each([
    ['a table keyed by a nullable column', NOTES_TABLE],
    ['a table that also has a column named _rowid_', NOTES_TABLE_WITH_ROWID_COLUMN],
  ])(
    'keeps every row that commits while a compaction copies a plaintext database with %s',
    async (_, notesTable) => {
      sirannon = new Sirannon({ driver: betterSqlite3({ rowCounts: true, sqliteBindingPath: binding ?? undefined }) })
      const path = join(dir, 'notes.db')
      const db = await sirannon.open('notes', path)
      const committed = new CommittedRows(db)
      await committed.seed(notesTable)

      const compaction = db.compact()
      expect(await writeUntilSettled(committed, compaction)).toBeGreaterThan(1)
      expect((await compaction).bytesAfter).toBeGreaterThan(0)
      for (let n = 0; n < WRITES_PER_BURST; n++) await committed.burst()

      await sirannon.close('notes')
      expectFileHolds(path, null, committed)
    },
    60_000,
  )

  it('keeps every row that commits while a key change copies an encrypted database', async () => {
    sirannon = new Sirannon({ driver: betterSqlite3({ encryption: true, sqliteBindingPath: binding ?? undefined }) })
    const firstKey = randomBytes(32)
    const secondKey = randomBytes(32)
    const path = join(dir, 'notes.db')
    const db = await sirannon.open('notes', path, { encryption: { key: () => Uint8Array.from(firstKey) } })
    const committed = new CommittedRows(db)
    await committed.seed(NOTES_TABLE)

    let calls = 0
    const change = db.changeEncryption({
      key: async () => {
        calls++
        if (calls === 2) {
          for (let n = 0; n < WRITES_PER_BURST; n++) await committed.burst()
          await committed.restockOrders()
        }
        return Uint8Array.from(secondKey)
      },
    })
    expect(await writeUntilSettled(committed, change)).toBeGreaterThan(1)
    expect((await change).change.state).toBe('done')
    for (let n = 0; n < WRITES_PER_BURST; n++) await committed.burst()

    await sirannon.close('notes')
    expectFileHolds(path, secondKey, committed)
  }, 60_000)
})
