import { randomBytes } from 'node:crypto'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import type { Database } from '../../../core/database.js'
import type { SQLiteDriver } from '../../../core/driver/types.js'
import type { EncryptionOptions } from '../../../core/encryption/types.js'
import { Sirannon } from '../../../core/sirannon.js'
import type { DatabaseOptions } from '../../../core/types.js'
import { betterSqlite3 } from '../../../drivers/better-sqlite3/index.js'
import { nodeSqlite } from '../../../drivers/node/index.js'
import { PrimaryReplicaTopology, ReplicationEngine } from '../../../replication/index.js'
import { InMemoryTransport, MemoryBus } from '../../../transport/memory/index.js'
import { readWithMultipleCiphersAegis } from '../../helpers/independent-aegis.js'
import { builtSirannonSqliteBindingPath, SIRANNON_SQLITE_REQUIRED } from '../../helpers/sirannon-sqlite.js'

const binding = builtSirannonSqliteBindingPath()

const LIMIT_MS = 60
const PROMPT_FAILURE_BOUND_MS = 3000
const SEEDED_ENTRIES = 40
const SLOW_COUNT_SQL =
  'SELECT count(*) AS n FROM (WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c LIMIT 2000000000) SELECT n FROM c)'
const SLOW_STAMP_SQL = `UPDATE ledger SET entry = entry || (${SLOW_COUNT_SQL}) WHERE id = ?`
const MEDIUM_COUNT_SQL =
  'SELECT count(*) AS n FROM (WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c LIMIT 1500000) SELECT n FROM c)'
const FAST_CALL_LIMIT_MS = 250
const STALE_INTERRUPT_WATCH_MS = FAST_CALL_LIMIT_MS * 2
const EXPIRED_TIMER_ROUNDS = 6
const INSERT_SQL = 'INSERT INTO ledger (entry) VALUES (?)'

interface LedgerRow {
  id: number
  entry: string
}

const key = randomBytes(32)

function withKey(): { encryption: EncryptionOptions } {
  return { encryption: { key: () => Uint8Array.from(key) } }
}

function interruptingDriver(): SQLiteDriver {
  return betterSqlite3({ encryption: true, executionTimeouts: true, sqliteBindingPath: binding ?? undefined })
}

function fileLedger(path: string): string[] {
  return readWithMultipleCiphersAegis<LedgerRow>(path, key, 'SELECT id, entry FROM ledger ORDER BY id').map(
    row => row.entry,
  )
}

function fileChangeCount(path: string): number {
  return readWithMultipleCiphersAegis<{ n: number }>(path, key, 'SELECT count(*) AS n FROM _sirannon_changes')[0].n
}

function seededEntries(): string[] {
  return Array.from({ length: SEEDED_ENTRIES }, (_, at) => `seed-${at}`)
}

async function callUntil(endMs: number, call: () => Promise<unknown>): Promise<void> {
  do {
    await call()
  } while (performance.now() < endMs)
}

async function timed<T>(call: () => Promise<T>): Promise<{ error: unknown; elapsedMs: number }> {
  const started = performance.now()
  try {
    await call()
    return { error: undefined, elapsedMs: performance.now() - started }
  } catch (error) {
    return { error, elapsedMs: performance.now() - started }
  }
}

let dir: string
let registries: Sirannon[]

function registry(driver: SQLiteDriver): Sirannon {
  const sirannon = new Sirannon({ driver })
  registries.push(sirannon)
  return sirannon
}

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), 'sirannon-execution-timeouts-'))
  registries = []
})

afterEach(async () => {
  for (const sirannon of registries) await sirannon.shutdown().catch(() => undefined)
  rmSync(dir, { recursive: true, force: true })
})

describe.skipIf(binding === null && !SIRANNON_SQLITE_REQUIRED)(
  'an execution time limit on the encrypted better-sqlite3 driver',
  () => {
    async function openLedger(
      options: DatabaseOptions = {},
    ): Promise<{ db: Database; path: string; delivered: string[] }> {
      const path = join(dir, 'ledger.db')
      const db = await registry(interruptingDriver()).open('ledger', path, { ...withKey(), ...options })
      await db.execute('CREATE TABLE ledger (id INTEGER PRIMARY KEY, entry TEXT NOT NULL)')
      await db.watch('ledger')
      await db.executeBatch(
        INSERT_SQL,
        seededEntries().map(entry => [entry]),
      )
      const delivered: string[] = []
      db.on('ledger').subscribe<LedgerRow>(event => {
        if (!event.row.entry?.startsWith('seed-')) delivered.push(event.row.entry ?? '')
      })
      return { db, path, delivered }
    }

    it('commits the other replicated writes when one caller exceeds its SQLite execution limit', async () => {
      const { db, path } = await openLedger({ writerWorker: true })
      const engine = new ReplicationEngine(db, {
        nodeId: 'ledger-primary',
        topology: new PrimaryReplicaTopology('primary'),
        transport: new InMemoryTransport(new MemoryBus()),
      })
      await engine.start()
      try {
        const outcomes = await Promise.allSettled([
          db.execute(INSERT_SQL, ['first']),
          db.executeTransaction(
            [
              { sql: INSERT_SQL, params: ['interrupted'] },
              { sql: SLOW_STAMP_SQL, params: [1] },
            ],
            { executionTimeoutMs: LIMIT_MS },
          ),
          db.execute(INSERT_SQL, ['last']),
        ])
        expect(outcomes).toMatchObject([
          { status: 'fulfilled' },
          { status: 'rejected', reason: { code: 'EXECUTION_TIMEOUT' } },
          { status: 'fulfilled' },
        ])
        await expect(
          db.transaction(async tx => {
            await tx.execute(INSERT_SQL, ['cancelled'])
            await expect(db.query(MEDIUM_COUNT_SQL, undefined, { executionTimeoutMs: 5 })).rejects.toMatchObject({
              code: 'EXECUTION_TIMEOUT',
            })
          }),
        ).rejects.toMatchObject({ code: 'EXECUTION_TIMEOUT' })
        expect(fileLedger(path)).toEqual([...seededEntries(), 'first', 'last'])
      } finally {
        await engine.stop()
      }
    })

    it('can retry a replicated migration whose callback caught a read timeout', async () => {
      const { db, path } = await openLedger({ writerWorker: true })
      const engine = new ReplicationEngine(db, {
        topology: new PrimaryReplicaTopology('primary'),
        transport: new InMemoryTransport(new MemoryBus()),
      })
      await engine.start()
      try {
        await expect(
          db.migrate([
            {
              version: 1,
              name: 'adjustment',
              up: async tx => {
                await tx.execute(INSERT_SQL, ['cancelled'])
                await expect(
                  engine.query(MEDIUM_COUNT_SQL, undefined, { executionTimeoutMs: 5 }),
                ).rejects.toMatchObject({
                  code: 'EXECUTION_TIMEOUT',
                })
              },
            },
          ]),
        ).rejects.toMatchObject({ code: 'EXECUTION_TIMEOUT' })
        await db.migrate([{ version: 1, name: 'adjustment', up: "INSERT INTO ledger (entry) VALUES ('adjusted')" }])
        expect(fileLedger(path)).toEqual([...seededEntries(), 'adjusted'])
      } finally {
        await engine.stop()
      }
    })

    for (const writerWorker of [false, true]) {
      it(`rolls back a transaction interrupted on its second statement and takes the next write at once, with the writer worker set to ${writerWorker}`, async () => {
        const { db, path, delivered } = await openLedger({ writerWorker })
        const changesBefore = fileChangeCount(path)

        const outcome = await timed(() =>
          db.transaction(
            async tx => {
              await tx.execute(INSERT_SQL, ['rolled-back'])
              await tx.execute(SLOW_STAMP_SQL, [1])
            },
            { executionTimeoutMs: LIMIT_MS },
          ),
        )

        expect(outcome.error).toMatchObject({ code: 'EXECUTION_TIMEOUT', name: 'ExecutionTimeoutError' })
        expect(outcome.elapsedMs).toBeLessThan(PROMPT_FAILURE_BOUND_MS)
        expect(fileLedger(path)).toEqual(seededEntries())
        expect(fileChangeCount(path)).toBe(changesBefore)

        await expect(db.execute(INSERT_SQL, ['after-timeout'])).resolves.toMatchObject({ changes: 1 })
        expect(fileLedger(path)).toEqual([...seededEntries(), 'after-timeout'])
        expect(fileChangeCount(path)).toBe(changesBefore + 1)
        await expect.poll(() => delivered).toEqual(['after-timeout'])
      })

      it(`commits nothing from a statement queued behind a write that runs past the limit, with the writer worker set to ${writerWorker}`, async () => {
        const { db, path, delivered } = await openLedger({ writerWorker })
        const changesBefore = fileChangeCount(path)
        const slowInsert = `INSERT INTO ledger (entry) SELECT 'slow-' || n FROM (WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c LIMIT 2000000000) SELECT n FROM c) RETURNING id`

        const outcome = await timed(() =>
          db.transaction(
            async tx => {
              await Promise.allSettled([
                tx.queryWithColumns(slowInsert, [], { maxRows: 1 }),
                tx.queryWithColumns(`${INSERT_SQL} RETURNING id`, ['queued'], { maxRows: 1 }),
                tx.execute(INSERT_SQL, ['queued-execute']),
                db.execute(INSERT_SQL, ['queued-joined']),
                db.execute(INSERT_SQL, ['queued-joined-again']),
              ])
            },
            { executionTimeoutMs: LIMIT_MS },
          ),
        )

        expect(outcome.error).toMatchObject({ code: 'EXECUTION_TIMEOUT' })
        expect(outcome.elapsedMs).toBeLessThan(PROMPT_FAILURE_BOUND_MS)
        expect(fileLedger(path)).toEqual(seededEntries())
        expect(fileChangeCount(path)).toBe(changesBefore)

        await expect(db.execute(INSERT_SQL, ['after-timeout'])).resolves.toMatchObject({ changes: 1 })
        await expect.poll(() => delivered).toEqual(['after-timeout'])
      })

      it(`rolls back a transaction whose capped column read runs past the limit, with the writer worker set to ${writerWorker}`, async () => {
        const { db, path, delivered } = await openLedger({ writerWorker })
        const changesBefore = fileChangeCount(path)

        const outcome = await timed(() =>
          db.transaction(
            async tx => {
              await tx.execute(INSERT_SQL, ['rolled-back'])
              await tx.queryWithColumns(SLOW_COUNT_SQL, [], { maxRows: 1 })
            },
            { executionTimeoutMs: LIMIT_MS },
          ),
        )

        expect(outcome.error).toMatchObject({ code: 'EXECUTION_TIMEOUT', name: 'ExecutionTimeoutError' })
        expect(outcome.elapsedMs).toBeLessThan(PROMPT_FAILURE_BOUND_MS)
        expect(fileLedger(path)).toEqual(seededEntries())
        expect(fileChangeCount(path)).toBe(changesBefore)

        await expect(db.execute(INSERT_SQL, ['after-timeout'])).resolves.toMatchObject({ changes: 1 })
        await expect.poll(() => delivered).toEqual(['after-timeout'])
      })
    }

    it('rolls back the whole enclosing transaction when a joined write times out under its own limit', async () => {
      const { db, path, delivered } = await openLedger()
      const changesBefore = fileChangeCount(path)

      const outcome = await timed(() =>
        db.transaction(async () => {
          await db.execute(INSERT_SQL, ['joined-before'])
          await db.execute(SLOW_STAMP_SQL, [2], { executionTimeoutMs: LIMIT_MS }).catch(() => undefined)
          await db.execute(INSERT_SQL, ['joined-after']).catch(() => undefined)
        }),
      )

      expect(outcome.error).toMatchObject({ code: 'EXECUTION_TIMEOUT' })
      expect(fileLedger(path)).toEqual(seededEntries())
      expect(fileChangeCount(path)).toBe(changesBefore)

      await expect(db.execute(INSERT_SQL, ['after-joined'])).resolves.toMatchObject({ changes: 1 })
      await expect.poll(() => delivered).toEqual(['after-joined'])
    })

    it('never interrupts a later call after a limited call returns in time', async () => {
      const { db, path } = await openLedger()
      for (let round = 0; round < EXPIRED_TIMER_ROUNDS; round++) {
        const readLimitedAt = performance.now()
        await db.query('SELECT 1 AS one', [], { executionTimeoutMs: FAST_CALL_LIMIT_MS })
        await callUntil(readLimitedAt + STALE_INTERRUPT_WATCH_MS, () => db.query(MEDIUM_COUNT_SQL))
        const writeLimitedAt = performance.now()
        await db.execute(INSERT_SQL, [`fast-${round}`], { executionTimeoutMs: FAST_CALL_LIMIT_MS })
        await callUntil(writeLimitedAt + STALE_INTERRUPT_WATCH_MS, () =>
          db.execute(`UPDATE ledger SET entry = entry WHERE id = (${MEDIUM_COUNT_SQL}) % 7`),
        )
      }
      expect(fileLedger(path)).toHaveLength(SEEDED_ENTRIES + EXPIRED_TIMER_ROUNDS)
    }, 60_000)
  },
)

describe('an execution time limit on a driver that cannot interrupt a statement', () => {
  it('refuses the limit with a clear error before it writes anything', async () => {
    for (const [name, driver] of [
      ['plain', betterSqlite3()],
      ['node', nodeSqlite()],
    ] as const) {
      const db = await registry(driver).open(name, join(dir, `${name}.db`))
      await db.execute('CREATE TABLE ledger (id INTEGER PRIMARY KEY, entry TEXT NOT NULL)')
      let callbackRuns = 0
      const limited = { executionTimeoutMs: LIMIT_MS }

      const refusals = [
        db.query('SELECT 1', [], limited),
        db.execute(INSERT_SQL, ['refused'], limited),
        db.executeBatch(INSERT_SQL, [['refused']], limited),
        db.executeTransaction([{ sql: INSERT_SQL, params: ['refused'] }], limited),
        db.transaction(async tx => {
          callbackRuns++
          await tx.execute(INSERT_SQL, ['refused'])
        }, limited),
      ]
      for (const refusal of refusals) {
        await expect(refusal).rejects.toMatchObject({
          code: 'EXECUTION_TIMEOUT_UNSUPPORTED',
          message: expect.stringContaining('executionTimeouts'),
        })
      }

      expect(callbackRuns).toBe(0)
      await expect(db.query('SELECT count(*) AS n FROM ledger')).resolves.toEqual([{ n: 0 }])
    }
  })
})
