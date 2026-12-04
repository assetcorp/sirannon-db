import { chmodSync, existsSync, statSync } from 'node:fs'
import { setImmediate, setTimeout } from 'node:timers/promises'
import { threadId } from 'node:worker_threads'
import BetterSqlite3 from 'better-sqlite3'
import { afterEach, beforeEach, expect, it } from 'vitest'
import type { DatabaseOptions } from '../../../core/types.js'
import { nodeSqlite } from '../../../drivers/node/index.js'
import { EXIT_TABLE, exitingDriver } from '../../helpers/fault-drivers/exiting-driver.js'
import { EXECUTING_THREAD_ID, threadRecordingDriver } from '../../helpers/fault-drivers/thread-recording-driver.js'
import { connectionsHeldOn } from '../registry/sqlite-oracle.js'
import { columnRaw, createWorkspace, eventually } from './harness.js'

let workspace: ReturnType<typeof createWorkspace>
beforeEach(() => {
  workspace = createWorkspace('shared')
})
afterEach(() => workspace.dispose())

it('rejects invalid limits and settings before creating the file and releases the registry identifier', async () => {
  const registry = workspace.registry()
  const path = workspace.path('settings.db')
  for (const [options, code] of [
    [{ maxSizeBytes: 0 }, 'INVALID_SIZE_LIMIT'],
    [{ maxSizeBytes: 1.5 }, 'INVALID_SIZE_LIMIT'],
    [{ connectionSettings: { secureDelete: 'yes' } }, 'INVALID_CONNECTION_SETTINGS'],
    [{ connectionSettings: { max_page_count: 1 } }, 'INVALID_CONNECTION_SETTINGS'],
  ] as const) {
    await expect(registry.open('settings', path, options as DatabaseOptions)).rejects.toMatchObject({ code })
    expect(existsSync(path)).toBe(false)
  }
  expect(() => workspace.registry({ writerPoolSize: 0 })).toThrow()
  await expect(registry.open('settings', path, { maxSizeBytes: 1 })).rejects.toMatchObject({
    code: 'DATABASE_SIZE_LIMIT',
  })
  expect(existsSync(path) ? statSync(path).size : 0).toBe(0)
  const db = await registry.open('settings', path, { maxSizeBytes: 4096 })
  await expect(db.execute('CREATE TABLE entries(value)')).rejects.toMatchObject({ code: 'DATABASE_SIZE_LIMIT' })
})

it.each(['better-sqlite3', 'node:sqlite'])('rolls back concurrent writes after %s reaches its limit', async name => {
  const registry = workspace.registry(name === 'node:sqlite' ? { driver: nodeSqlite() } : {})
  const db = await registry.open('entries', workspace.path('concurrent.db'), { maxSizeBytes: 64 * 1024 })
  await db.execute('CREATE TABLE entries(value BLOB)')
  await expect(
    db.transaction(async tx => {
      await Promise.allSettled([
        tx.execute('INSERT INTO entries VALUES (zeroblob(66000))'),
        tx.execute('INSERT INTO entries VALUES (1)'),
      ])
    }),
  ).rejects.toMatchObject({ code: 'DATABASE_SIZE_LIMIT' })
  expect(columnRaw(db.path, 'SELECT count(*) FROM entries')).toEqual([0n])
})

it('preserves transactions on other files while a shared writer waits for a lock during close', async () => {
  const registry = workspace.registry({ writerPoolSize: 1 })
  const held = await registry.open('held', workspace.path('held.db'))
  const idle = await registry.open('idle', workspace.path('idle.db'))
  const peer = await registry.open('peer', workspace.path('peer.db'))
  await held.execute('CREATE TABLE entries(value)')
  await peer.execute('CREATE TABLE entries(value)')
  const other = new BetterSqlite3(held.path)
  try {
    other.exec('BEGIN IMMEDIATE')
    await peer.transaction(async tx => {
      await tx.execute('INSERT INTO entries VALUES (1)')
      const writing = held.execute('INSERT INTO entries VALUES (2)')
      await setImmediate()
      await Promise.all([writing, idle.close(), setTimeout(1400).then(() => other.exec('ROLLBACK'))])
    })
  } finally {
    other.close()
  }
  expect(columnRaw(held.path, 'SELECT value FROM entries')).toEqual([2n])
  expect(columnRaw(peer.path, 'SELECT value FROM entries')).toEqual([1n])
})

it('releases a pooled writer when a damaged database cannot finish opening', async () => {
  const path = workspace.path('damaged.db')
  const raw = new BetterSqlite3(path)
  raw.exec('CREATE TABLE _sirannon_meta (unexpected TEXT)')
  raw.close()
  const registry = workspace.registry({ writerPoolSize: 1 })
  await registry.open('peer', workspace.path('peer.db'))
  await expect(registry.open('damaged', path)).rejects.toMatchObject({ code: 'DATABASE_OPEN_FAILED' })
  expect(connectionsHeldOn(path)).toBe(false)
})

it.each([
  false,
  true,
])('restores the configured busy timeout after a checkpoint with writerWorker=%s', async writerWorker => {
  const registry = workspace.registry({ writerPoolSize: 1 })
  const db = await registry.open('entries', workspace.path('checkpoint.db'), {
    writerWorker,
    connectionSettings: { busyTimeoutMs: 100 },
  })
  await db.execute('CREATE TABLE entries(value)')
  await db.execute('INSERT INTO entries VALUES (1)')
  expect((await db.checkpoint()).emptied).toBe(true)
  expect(await db.transaction(tx => tx.query('PRAGMA busy_timeout'))).toEqual([{ timeout: 100 }])
  expect(columnRaw(db.path, 'SELECT value FROM entries')).toEqual([1n])
})

it('reads an oversized rollback-journal file without changing its journal', async () => {
  const path = workspace.path('oversized.db')
  const raw = new BetterSqlite3(path)
  raw.exec('PRAGMA journal_mode=DELETE; CREATE TABLE entries(value); INSERT INTO entries VALUES (3)')
  raw.close()
  const registry = workspace.registry({ writerPoolSize: 1 })
  const db = await registry.open('entries', path, { maxSizeBytes: 1 })
  expect(db.readOnly).toBe(true)
  expect(await db.query('SELECT value FROM entries')).toEqual([{ value: 3 }])
  expect(columnRaw(path, 'PRAGMA journal_mode')).toEqual(['delete'])
  await db.close()
  chmodSync(path, 0o444)
  try {
    const reader = await registry.open('entries', path, { maxSizeBytes: 1 })
    expect(await reader.query('SELECT value FROM entries')).toEqual([{ value: 3 }])
    expect(reader.readOnly).toBe(true)
  } finally {
    chmodSync(path, 0o600)
  }
})

it('restores the cap and secure deletion after both idle connections close', async () => {
  const registry = workspace.registry({ writerPoolSize: 1 })
  const path = workspace.path('idle.db')
  const db = await registry.open('entries', path, {
    maxSizeBytes: 16 * 4096,
    connectionSettings: { secureDelete: 'fast' },
    connectionIdleTimeout: 50,
  })
  await db.execute('CREATE TABLE entries(value BLOB)')
  await db.query('SELECT count(*) FROM entries')
  await eventually(() => !connectionsHeldOn(path), 'the idle writer and reader to close')
  expect(await db.query('PRAGMA secure_delete')).toEqual([{ secure_delete: 2 }])
  expect(await db.transaction(tx => tx.query('PRAGMA secure_delete'))).toEqual([{ secure_delete: 2 }])
  await expect(db.execute('INSERT INTO entries VALUES (zeroblob(66000))')).rejects.toMatchObject({
    code: 'DATABASE_SIZE_LIMIT',
  })
  expect(columnRaw(path, 'SELECT count(*) FROM entries')).toEqual([0n])
})

it('shares two writer threads across six files and isolates transactions and connection settings', async () => {
  const registry = workspace.registry({ writerPoolSize: 2, driver: threadRecordingDriver() })
  const databases = await Promise.all(
    Array.from({ length: 6 }, (_, i) =>
      registry.open(String(i), workspace.path(i + '.db'), { connectionSettings: { busyTimeoutMs: i + 80 } }),
    ),
  )
  const threads = await Promise.all(
    databases.map(async (db, i) => {
      await db.execute('CREATE TABLE entries(label TEXT, thread INTEGER)')
      await db.execute(`INSERT INTO entries VALUES (?, ${EXECUTING_THREAD_ID})`, [db.id])
      expect(await db.transaction(tx => tx.query('PRAGMA busy_timeout'))).toEqual([{ timeout: i + 80 }])
      return columnRaw(db.path, 'SELECT thread FROM entries')[0]
    }),
  )
  expect(new Set(threads).size).toBe(2)
  expect(threads).not.toContain(BigInt(threadId))
  const peer = databases.find((db, i) => i > 0 && threads[i] === threads[0] && db !== databases[0])
  if (!peer) throw new Error('Expected two databases to share a worker')
  await expect(
    databases[0].transaction(async tx => {
      await tx.execute("INSERT INTO entries VALUES ('rolled back', 0)")
      await peer.execute("INSERT INTO entries VALUES ('committed', 0)")
      throw new Error('cancel')
    }),
  ).rejects.toThrow('cancel')
  expect(columnRaw(databases[0].path, 'SELECT label FROM entries')).toEqual(['0'])
  expect(columnRaw(peer.path, 'SELECT label FROM entries')).toEqual([peer.id, 'committed'])
})

it('reapplies each database limit and settings after their shared thread exits', async () => {
  const registry = workspace.registry({ writerPoolSize: 1, driver: exitingDriver() })
  const open = (id: string, pages: number) =>
    registry.open(id, workspace.path(id + '.db'), {
      maxSizeBytes: pages * 4096,
      connectionSettings: { secureDelete: 'fast' },
    })
  const first = await open('first', 10)
  const second = await open('second', 20)
  await expect(first.execute(`INSERT INTO ${EXIT_TABLE} VALUES (1)`)).rejects.toMatchObject({
    code: 'WRITER_WORKER_EXIT',
  })
  for (const [db, pages] of [
    [first, 10],
    [second, 20],
  ] as const) {
    await db.execute('CREATE TABLE entries(value BLOB)')
    expect(await db.transaction(tx => tx.query('PRAGMA max_page_count'))).toEqual([{ max_page_count: pages }])
    expect(await db.query('PRAGMA secure_delete')).toEqual([{ secure_delete: 2 }])
    expect(await db.transaction(tx => tx.query('PRAGMA secure_delete'))).toEqual([{ secure_delete: 2 }])
    await expect(db.execute('INSERT INTO entries VALUES (zeroblob(100000))')).rejects.toMatchObject({
      code: 'DATABASE_SIZE_LIMIT',
    })
    expect(columnRaw(db.path, 'SELECT count(*) FROM entries')).toEqual([0n])
  }
})
