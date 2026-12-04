import { existsSync } from 'node:fs'
import { threadId } from 'node:worker_threads'
import { afterEach, beforeEach, expect, it } from 'vitest'
import type { DatabaseOptions } from '../../../core/types.js'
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
  const db = await registry.open('settings', path, { maxSizeBytes: 4096 })
  await expect(db.execute('CREATE TABLE entries(value)')).rejects.toMatchObject({ code: 'DATABASE_SIZE_LIMIT' })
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
