import { join } from 'node:path'
import BetterSqlite3 from 'better-sqlite3'
import { afterEach, expect, it } from 'vitest'
import {
  errorCodeOf,
  postJson,
  RawSocket,
  releaseServedRegistries,
  scratchDirectory,
  serveRegistry,
  trackedRegistry,
} from '../lib/served-registry.js'

afterEach(releaseServedRegistries)

it('refuses growth after compaction over HTTP and WebSocket and opens an oversized file for reads', async () => {
  const path = join(scratchDirectory('size-limit'), 'entries.db')
  const oracle = new BetterSqlite3(path)
  oracle.exec('PRAGMA page_size = 1024; CREATE TABLE entries(value BLOB)')
  oracle.close()
  const registry = trackedRegistry({ writerPoolSize: 1 })
  const db = await registry.open('entries', path, { maxSizeBytes: 16 * 1024 + 100 })
  await db.execute('INSERT INTO entries VALUES (zeroblob(10000))')
  await db.execute('DELETE FROM entries')
  await db.execute('VACUUM')
  const served = await serveRegistry(registry, { acceptSql: true })
  const route = '/db/entries/execute'
  const sql = 'INSERT INTO entries VALUES (zeroblob(16384))'
  const http = await postJson(served.base, route, { sql })
  expect([http.status, errorCodeOf(http.body)]).toEqual([507, 'DATABASE_SIZE_LIMIT'])
  const socket = await RawSocket.open(served.wsBase + '/db/entries')
  expect((await socket.request({ id: 'full', type: 'execute', sql })).error?.code).toBe('DATABASE_SIZE_LIMIT')
  await expect(db.migrate([{ version: 1, name: 'fill_entries', up: sql }])).rejects.toMatchObject({
    code: 'DATABASE_SIZE_LIMIT',
  })
  await expect(db.transaction(tx => tx.query("PRAGMA main.'max_page_count'(100)"))).rejects.toMatchObject({
    code: 'FORBIDDEN_SQL',
  })
  await expect(
    db.transaction(async tx => {
      await tx.execute(sql).catch(() => undefined)
      await tx.execute('INSERT INTO entries VALUES (1)')
    }),
  ).rejects.toMatchObject({ code: 'DATABASE_SIZE_LIMIT' })
  await db.execute('INSERT INTO entries VALUES (zeroblob(10000))')
  await db.close()
  const raw = new BetterSqlite3(path, { readonly: true })
  try {
    expect(raw.pragma('page_count', { simple: true })).toBeLessThanOrEqual(16)
    expect(raw.prepare('SELECT length(value) FROM entries').pluck().all()).toEqual([10000])
  } finally {
    raw.close()
  }
  const smaller = await registry.open('entries', path, { maxSizeBytes: 3 * 1024 })
  expect(smaller.readOnly).toBe(true)
  expect(await smaller.query('SELECT length(value) AS bytes FROM entries')).toEqual([{ bytes: 10000 }])
  await expect(smaller.execute('DELETE FROM entries')).rejects.toMatchObject({ code: 'READ_ONLY' })
})
