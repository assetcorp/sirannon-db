import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { pruneRacingDriver } from '../../helpers/fault-drivers/prune-racing-driver.js'
import {
  collect,
  createWorkspace,
  FAST_POLL_MS,
  pause,
  readRaw,
  type Workspace,
  waitFor,
  waitForCount,
  writeRaw,
} from './harness.js'

const HOUR_MS = 3_600_000
const SLOW_POLL_MS = 700
const BACKLOG_CHANGES = 200_000
const BACKLOG_DRAIN_MS = 45_000

let workspace: Workspace

beforeEach(() => {
  workspace = createWorkspace('retention')
})

afterEach(async () => {
  await workspace.dispose()
})

function changeLogSize(path: string): number {
  return Number(readRaw<{ n: bigint }>(path, 'SELECT count(*) AS n FROM _sirannon_changes')[0].n)
}

describe('change-log retention', () => {
  it('prunes delivered changes once they pass the retention window, including a window of zero or less', async () => {
    const retentions = [
      { name: 'zero', cdcRetention: 0 },
      { name: 'negative', cdcRetention: -HOUR_MS },
      { name: 'hour', cdcRetention: HOUR_MS },
    ]
    const writes = 40
    for (const { name, cdcRetention } of retentions) {
      const db = await workspace.open(name, { cdcRetention, cdcPollInterval: 1 })
      await db.execute('CREATE TABLE orders (id INTEGER PRIMARY KEY)')
      await db.watch('orders')
      const seen = collect(db.on('orders'))
      for (let id = 1; id <= writes; id++) await db.execute('INSERT INTO orders VALUES (?)', [id])
      await waitForCount(seen, writes)
      expect(seen.events.map(event => event.row.id)).toEqual(Array.from({ length: writes }, (_, index) => index + 1))
    }

    await waitFor(
      () => changeLogSize(workspace.path('zero')) === 0 && changeLogSize(workspace.path('negative')) === 0,
      'the delivered changes to leave the change log',
    )
    expect(changeLogSize(workspace.path('hour'))).toBe(writes)
  })

  it('keeps a change that commits between a poll that found the change log empty and the prune that follows it', async () => {
    const db = await workspace.open(
      'racing',
      { cdcRetention: -HOUR_MS, cdcPollInterval: 1 },
      pruneRacingDriver("INSERT INTO orders VALUES (1, 'committed while the log was pruned')"),
    )
    await db.execute('CREATE TABLE orders (id INTEGER PRIMARY KEY, note TEXT)')
    await db.watch('orders')
    const seen = collect(db.on('orders'))
    await db.execute("INSERT INTO orders VALUES (0, 'committed before the prune')")

    await waitForCount(seen, 2)
    expect(seen.events.map(event => event.row)).toEqual([
      { id: 0, note: 'committed before the prune' },
      { id: 1, note: 'committed while the log was pruned' },
    ])
  })

  it('prunes a database that nobody subscribes to, in the process that wrote the changes and after a restart', async () => {
    const registry = workspace.registry()
    const path = workspace.path('unsubscribed')
    const options = { cdcRetention: 400, cdcPollInterval: 1 }
    const db = await registry.open('unsubscribed', path, options)
    const kept = await workspace.open('unsubscribed-hour', { cdcRetention: HOUR_MS, cdcPollInterval: 1 })
    for (const target of [db, kept]) {
      await target.execute('CREATE TABLE orders (id INTEGER PRIMARY KEY)')
      await target.watch('orders')
      await target.executeBatch(
        'INSERT INTO orders VALUES (?)',
        Array.from({ length: 1_000 }, (_, index) => [index + 1]),
      )
    }

    await waitFor(() => changeLogSize(path) === 0, 'the expired changes to leave the log without a subscriber')
    await db.execute('INSERT INTO orders VALUES (1001)')
    await registry.close('unsubscribed')
    expect(changeLogSize(path)).toBe(1)

    await registry.open('unsubscribed', path, options)
    await waitFor(() => changeLogSize(path) === 0, 'the change from before the restart to leave the log')
    expect(readRaw(path, 'SELECT count(*) AS n FROM orders')).toEqual([{ n: 1_001n }])
    expect(changeLogSize(workspace.path('unsubscribed-hour'))).toBe(1_000)
  })

  it.each([
    { maker: 'the application', nodeId: '' },
    { maker: 'one device that has acknowledged nothing', nodeId: 'd0'.repeat(16) },
  ])('drains 200,000 expired changes that $maker made while writes keep committing between the deletes', async ({
    nodeId,
  }) => {
    const path = workspace.path('backlog')
    const registry = workspace.registry()
    const first = await registry.open('backlog', path, { cdcRetention: HOUR_MS })
    await first.execute('CREATE TABLE orders (id INTEGER PRIMARY KEY)')
    await first.watch('orders')
    await registry.close('backlog')
    writeRaw(
      path,
      `WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < ${BACKLOG_CHANGES})
       INSERT INTO _sirannon_changes (table_name, operation, row_id, new_data, changed_at, node_id)
       SELECT 'orders', 'INSERT', id, printf('{"id":%d,"note":"%.*c"}', id, 200, 'x'), unixepoch() - 7200, '${nodeId}' FROM n`,
    )
    if (nodeId !== '') {
      writeRaw(
        path,
        `CREATE TABLE _sirannon_device_cursors (device_id TEXT PRIMARY KEY, acked_seq INTEGER NOT NULL DEFAULT 0, updated_at REAL NOT NULL);
         INSERT INTO _sirannon_device_cursors VALUES ('${nodeId}', 0, unixepoch())`,
      )
    }

    const db = await registry.open('backlog', path, {
      cdcRetention: HOUR_MS,
      deviceCursorRetention: 24 * HOUR_MS,
      maxChangesHeldForDevice: 0,
      cdcPollInterval: 1,
    })
    await db.watch('orders')
    const oldestBetweenWrites = new Set<number>()
    const deadline = Date.now() + BACKLOG_DRAIN_MS
    let written = 0
    for (let oldest = 1; oldest <= BACKLOG_CHANGES; ) {
      if (Date.now() > deadline) throw new Error(`Timed out with change ${oldest} in the log`)
      await pause(1)
      await db.execute('INSERT INTO orders VALUES (?)', [++written])
      oldest = Number(readRaw<{ seq: bigint }>(path, 'SELECT min(seq) AS seq FROM _sirannon_changes')[0].seq)
      if (oldest > 1 && oldest <= BACKLOG_CHANGES) oldestBetweenWrites.add(oldest)
    }

    expect(oldestBetweenWrites.size).toBeGreaterThanOrEqual(5)
    expect(changeLogSize(path)).toBe(written)
  }, 60_000)
})

describe('the poll interval', () => {
  it('spaces reads of the change log by the interval, and an interval of zero still delivers', async () => {
    const slow = await workspace.open('slow', { cdcPollInterval: SLOW_POLL_MS })
    const instant = await workspace.open('instant', { cdcPollInterval: 0 })
    for (const db of [slow, instant]) {
      await db.execute('CREATE TABLE orders (id INTEGER PRIMARY KEY)')
      await db.watch('orders')
    }
    const slowSeen = collect(slow.on('orders'))
    const instantSeen = collect(instant.on('orders'))

    await slow.execute('INSERT INTO orders VALUES (1)')
    await instant.execute('INSERT INTO orders VALUES (1)')
    await waitForCount(slowSeen, 1)
    await waitForCount(instantSeen, 1)

    await slow.execute('INSERT INTO orders VALUES (2)')
    await instant.execute('INSERT INTO orders VALUES (2)')
    await pause(SLOW_POLL_MS / 3)
    expect([slowSeen.events.length, instantSeen.events.length]).toEqual([1, 2])

    await waitForCount(slowSeen, 2)
    expect(slowSeen.events.map(event => event.row.id)).toEqual([1, 2])
  })
})

describe('closing and reopening a database', () => {
  it('loses no change, whether it committed before the close, while the database was closed, or after it reopened', async () => {
    const registry = workspace.registry()
    const path = workspace.path('reopened')
    const db = await registry.open('reopened', path, { cdcPollInterval: FAST_POLL_MS })
    await db.execute('CREATE TABLE orders (id INTEGER PRIMARY KEY, phase TEXT NOT NULL)')
    await db.watch('orders')
    const beforeClose = collect(db.on('orders'))

    const inFlight = Array.from({ length: 30 }, (_, index) =>
      db.execute('INSERT INTO orders VALUES (?, ?)', [index + 1, 'in flight']),
    )
    const closing = registry.close('reopened')
    const outcomes = await Promise.allSettled(inFlight)
    await closing
    for (const outcome of outcomes) {
      if (outcome.status === 'rejected') expect(outcome.reason).toMatchObject({ code: 'DATABASE_CLOSED' })
    }
    writeRaw(path, "INSERT INTO orders VALUES (101, 'while closed'), (102, 'while closed')")

    const reopened = await registry.open('reopened', path, { cdcPollInterval: FAST_POLL_MS })
    const afterReopen = collect(reopened.on('orders'))
    await reopened.watch('orders')
    await reopened.execute("INSERT INTO orders VALUES (201, 'after reopening')")

    const committed = readRaw<{ id: bigint }>(path, 'SELECT id FROM orders ORDER BY id').map(row => Number(row.id))
    const fulfilled = outcomes.flatMap((outcome, index) => (outcome.status === 'fulfilled' ? [index + 1] : []))
    expect(committed).toEqual([...fulfilled, 101, 102, 201])
    await waitFor(() => afterReopen.events.some(event => event.row.id === 201), 'the write after reopening')

    const seenAfter = afterReopen.events.map(event => Number(event.row.id))
    const seenAnywhere = new Set([...beforeClose.events.map(event => Number(event.row.id)), ...seenAfter])
    expect([...seenAnywhere].sort((a, b) => a - b)).toEqual(committed)
    expect(new Set(seenAfter).size).toBe(seenAfter.length)
    expect(seenAfter.slice(-3)).toEqual([101, 102, 201])
    for (let index = 1; index < afterReopen.events.length; index++) {
      expect(afterReopen.events[index].seq > afterReopen.events[index - 1].seq).toBe(true)
    }
  })
})
