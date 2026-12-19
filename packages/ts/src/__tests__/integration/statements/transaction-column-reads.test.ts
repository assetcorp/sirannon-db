import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import type { Database } from '../../../core/database.js'
import type { Transaction } from '../../../core/transaction.js'
import type { QueryWithColumnsResult, TransactionColumnReadOptions } from '../../../core/types.js'
import { createWorkspace, DRIVER_PLACEMENTS, readRaw, type Workspace } from './harness.js'

const ENTRIES_SCHEMA = 'CREATE TABLE entries (id INTEGER PRIMARY KEY, memo TEXT NOT NULL, amount INTEGER NOT NULL)'
const ENTRIES_PER_WRITE = 40
const RETURNING_WRITE =
  "INSERT INTO entries (memo, amount) WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?) SELECT ? || printf('%03d', i), i FROM n RETURNING id, memo, amount"
const MARKER_WRITE = "INSERT INTO entries (memo, amount) VALUES ('marker', 0)"
const OUT_OF_RANGE_LIMITS: unknown[] = [-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, 2 ** 53, '5', null, true, 10n]

interface StoredEntry {
  id: number
  memo: string
  amount: number
}

function storedEntries(path: string): StoredEntry[] {
  return readRaw<{ id: bigint; memo: string; amount: bigint }>(
    path,
    'SELECT id, memo, amount FROM entries ORDER BY id',
  ).map(row => ({ id: Number(row.id), memo: row.memo, amount: Number(row.amount) }))
}

const BYTES_FOR_EACH_VALUE = 8
const VALUES_IN_A_RETURNED_ROW = 3

function oracleRowBytes(memo: string): number {
  return BYTES_FOR_EACH_VALUE * VALUES_IN_A_RETURNED_ROW + Buffer.byteLength(memo, 'utf8')
}

function prefixOf(caseIndex: number): string {
  return `é${caseIndex}-`
}

let workspace: Workspace

beforeEach(() => {
  workspace = createWorkspace('transaction-column-reads')
})

afterEach(async () => {
  await workspace.dispose()
})

describe.each(DRIVER_PLACEMENTS)('transaction column reads with $label', ({ driver, writerWorker }) => {
  async function openEntries(): Promise<{ db: Database; path: string }> {
    const path = workspace.path('entries.db')
    const db = await workspace.registry({ driver: driver() }).open('entries', path, { writerWorker })
    await db.execute(ENTRIES_SCHEMA)
    return { db, path }
  }

  it('returns the rows of a RETURNING write under every limit while the write makes every change, and reads the uncommitted rows', async () => {
    const { db, path } = await openEntries()
    const rowBytes = oracleRowBytes(`${prefixOf(0)}001`)
    const cases: { options: TransactionColumnReadOptions; returned: number; truncated: 'rows' | 'bytes' | null }[] = [
      { options: { maxRows: 0 }, returned: 0, truncated: 'rows' },
      { options: { maxRows: 3 }, returned: 3, truncated: 'rows' },
      { options: { maxRows: ENTRIES_PER_WRITE }, returned: ENTRIES_PER_WRITE, truncated: null },
      { options: { maxBytes: 0 }, returned: 0, truncated: 'bytes' },
      { options: { maxBytes: rowBytes * 4 - 1 }, returned: 3, truncated: 'bytes' },
      { options: { maxBytes: rowBytes * ENTRIES_PER_WRITE }, returned: ENTRIES_PER_WRITE, truncated: null },
      { options: { maxRows: 2, maxBytes: rowBytes * 2 }, returned: 2, truncated: 'rows' },
      { options: {}, returned: ENTRIES_PER_WRITE, truncated: null },
    ]

    const { writes, uncommitted, visibleOutside, lastInsertRowId } = await db.transaction(async tx => {
      const writes: QueryWithColumnsResult[] = []
      for (const [index, entry] of cases.entries()) {
        writes.push(await tx.queryWithColumns(RETURNING_WRITE, [ENTRIES_PER_WRITE, prefixOf(index)], entry.options))
      }
      const uncommitted = await tx.queryWithColumns('SELECT e.id, e.id, e.memo FROM entries e ORDER BY e.id', [], {
        maxRows: 5,
      })
      return { writes, uncommitted, visibleOutside: storedEntries(path).length, lastInsertRowId: tx.lastInsertRowId }
    })

    expect(visibleOutside).toBe(0)
    const stored = storedEntries(path)
    expect(stored).toHaveLength(ENTRIES_PER_WRITE * cases.length)
    const storedById = new Map(stored.map(entry => [entry.id, entry]))
    for (const [index, entry] of cases.entries()) {
      const prefix = prefixOf(index)
      const written = stored.filter(row => row.memo.startsWith(prefix))
      expect(
        written.map(row => row.amount),
        prefix,
      ).toEqual(Array.from({ length: ENTRIES_PER_WRITE }, (_, at) => at + 1))
      const write = writes[index]
      expect(
        write.columns.map(column => column.name),
        prefix,
      ).toEqual(['id', 'memo', 'amount'])
      expect(write.truncated, prefix).toBe(entry.truncated)
      expect(write.rows, prefix).toHaveLength(entry.returned)
      expect(new Set(write.rows.map(row => row[0])).size, prefix).toBe(entry.returned)
      for (const row of write.rows) {
        const [id, memo, amount] = row
        expect({ id, memo, amount }, prefix).toEqual(storedById.get(Number(id)))
      }
    }
    expect(uncommitted.columns.map(column => column.name)).toEqual(['id', 'id', 'memo'])
    expect(uncommitted.truncated).toBe('rows')
    expect(uncommitted.rows).toEqual(stored.slice(0, 5).map(entry => [entry.id, entry.id, entry.memo]))
    expect(lastInsertRowId).toBe(stored[stored.length - 1].id)

    await expect(
      db.transaction(async tx => {
        await tx.queryWithColumns(RETURNING_WRITE, [ENTRIES_PER_WRITE, 'rolled-back-'], { maxRows: 1 })
        throw new Error('the callback failed after its capped write')
      }),
    ).rejects.toThrow('the callback failed after its capped write')
    expect(storedEntries(path)).toEqual(stored)
  })

  it('refuses a bad limit, a closed handle, and a hook refusal before the write changes a row', async () => {
    const { db, path } = await openEntries()
    const removeHook = db.onBeforeQuery(context => {
      if (context.sql.includes('refused by the hook')) throw new Error('the hook refused it')
    })
    let leaked: Transaction | undefined

    await db.transaction(async tx => {
      leaked = tx
      for (const limit of OUT_OF_RANGE_LIMITS) {
        for (const name of ['maxRows', 'maxBytes']) {
          const options = { [name]: limit } as TransactionColumnReadOptions
          await expect(
            tx.queryWithColumns(RETURNING_WRITE, [ENTRIES_PER_WRITE, 'refused-limit-'], options),
            `${name}: ${String(limit)}`,
          ).rejects.toMatchObject({ code: 'INVALID_READ_LIMIT' })
        }
      }
      await expect(
        tx.queryWithColumns(`${RETURNING_WRITE} -- refused by the hook`, [ENTRIES_PER_WRITE, 'refused-hook-'], {
          maxRows: 1,
        }),
      ).rejects.toThrow('the hook refused it')
      await tx.execute(MARKER_WRITE)
    })
    removeHook()

    if (leaked === undefined) throw new Error('the callback never received its transaction')
    await expect(
      leaked.queryWithColumns(RETURNING_WRITE, [ENTRIES_PER_WRITE, 'leaked-'], { maxRows: 1 }),
    ).rejects.toMatchObject({ code: 'TRANSACTION_CLOSED' })
    expect(storedEntries(path).map(entry => entry.memo)).toEqual(['marker'])
  })

  it('refuses every later statement and the commit once a failed statement makes SQLite roll the transaction back', async () => {
    const { db, path } = await openEntries()
    await db.execute("INSERT INTO entries (id, memo, amount) VALUES (1, 'kept', 1)")
    const before = storedEntries(path)
    const rollingBack =
      "INSERT OR ROLLBACK INTO entries (id, memo, amount) VALUES (2, 'new', 2), (1, 'clash', 1) RETURNING id"
    const afterRollback: [string, (tx: Transaction) => Promise<unknown>][] = [
      ['execute', tx => tx.execute("INSERT INTO entries (memo, amount) VALUES ('after', 3)")],
      ['query', tx => tx.query("INSERT INTO entries (memo, amount) VALUES ('after', 3) RETURNING id")],
      [
        'queryWithColumns',
        tx =>
          tx.queryWithColumns("INSERT INTO entries (memo, amount) VALUES ('after', 3) RETURNING id", [], {
            maxRows: 0,
          }),
      ],
    ]

    for (const [label, later] of afterRollback) {
      const refusals: unknown[] = []
      await expect(
        db.transaction(async tx => {
          await tx.queryWithColumns(rollingBack, [], { maxRows: 0 }).catch(error => refusals.push(error))
          await later(tx).catch(error => refusals.push(error))
        }),
        label,
      ).rejects.toMatchObject({ code: 'TRANSACTION_ERROR' })
      expect(
        refusals.map(error => (error as { code?: string }).code),
        label,
      ).toEqual(['QUERY_ERROR', 'TRANSACTION_ERROR'])
      expect(storedEntries(path), label).toEqual(before)
    }

    await expect(
      db.transaction(async tx => {
        await Promise.allSettled([
          tx.queryWithColumns(rollingBack, [], { maxRows: 0 }),
          db.execute("INSERT INTO entries (memo, amount) VALUES ('joined', 3)"),
          tx.execute("INSERT INTO entries (memo, amount) VALUES ('overlapping', 3)"),
          db.execute("INSERT INTO entries (memo, amount) VALUES ('joined again', 3)"),
        ])
      }),
    ).rejects.toMatchObject({ code: 'TRANSACTION_ERROR' })
    expect(storedEntries(path)).toEqual(before)

    await db.execute("INSERT INTO entries (memo, amount) VALUES ('next', 4)")
    expect(storedEntries(path).map(entry => entry.memo)).toEqual(['kept', 'next'])
  })

  it('commits none of the statements still waiting when the callback fails, at the top level and in a nested transaction', async () => {
    const { db, path } = await openEntries()
    await db.execute("INSERT INTO entries (id, memo, amount) VALUES (1, 'kept', 1)")
    const clash = "INSERT INTO entries (id, memo, amount) VALUES (1, 'clash', 1)"
    const outcomes: Promise<string>[] = []

    function failTogether(tx: Transaction): Promise<unknown> {
      const statements = [
        tx.execute(clash),
        tx.execute("INSERT INTO entries (memo, amount) VALUES ('queued', 2)"),
        tx.query("INSERT INTO entries (memo, amount) VALUES ('queued', 3) RETURNING id"),
        tx.queryWithColumns(RETURNING_WRITE, [ENTRIES_PER_WRITE, 'queued-'], { maxRows: 1 }),
        tx.execute("INSERT INTO entries (memo, amount) VALUES ('queued', 4)"),
      ]
      outcomes.push(
        ...statements.map(statement =>
          statement.then(
            () => 'done',
            error => (error as { code?: string }).code ?? 'none',
          ),
        ),
      )
      return Promise.all(statements)
    }

    await expect(db.transaction(failTogether)).rejects.toMatchObject({ code: 'QUERY_ERROR' })
    expect(storedEntries(path).map(entry => entry.memo)).toEqual(['kept'])

    await db.transaction(async tx => {
      await tx.execute(MARKER_WRITE)
      await expect(db.transaction(failTogether)).rejects.toMatchObject({ code: 'QUERY_ERROR' })
      await tx.execute("INSERT INTO entries (memo, amount) VALUES ('after nested', 5)")
    })

    const settled = await Promise.all(outcomes)
    expect(settled.filter(outcome => outcome === 'QUERY_ERROR')).toHaveLength(2)
    expect(storedEntries(path).map(entry => entry.memo)).toEqual(['kept', 'marker', 'after nested'])
  })
})
