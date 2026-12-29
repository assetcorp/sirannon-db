import { afterEach, describe, expect, it } from 'vitest'
import { encodeHlc } from '../lib/device-sync-oracle.js'
import { readSqlite, releaseServedRegistries } from '../lib/served-registry.js'
import {
  DEVICE,
  type DeviceServer,
  destroyClients,
  deviceChange,
  pause,
  push,
  serverChangeLog,
  startDeviceServer,
  storedNotes,
  wireBatch,
  writeAroundSirannon,
} from './harness.js'

const EXPIRES_AT_ONCE_MS = -3_600_000
const PRUNING_DEADLINE_MS = 20_000
const TENANT = '0b0e7a52-5b0c-4a39-9d6f-3f5d2c1b7a90'
const DEPARTED = '7d1c9e34-aa10-4c77-8f0e-9b8a7c6d5e4f'
const PRESENT = 'c2f8d1b6-1e2d-4b3c-a4f5-6d7e8f901a2b'

let server: DeviceServer | undefined

afterEach(async () => {
  destroyClients(server)
  server = undefined
  await releaseServedRegistries()
})

async function serve(): Promise<DeviceServer> {
  server = await startDeviceServer({
    database: { cdcRetention: EXPIRES_AT_ONCE_MS },
    server: { authenticate: () => ({ userId: 'u_amara' }) },
  })
  return server
}

async function changeLogToEmpty(path: string): Promise<void> {
  const deadline = Date.now() + PRUNING_DEADLINE_MS
  while (serverChangeLog(path).length > 0) {
    if (Date.now() > deadline) throw new Error('Timed out waiting for the change log to empty')
    await pause(50)
  }
}

function versionedColumns(path: string, table: string): Record<string, string[]> {
  const rows = readSqlite<{ row_id: string; column_name: string }>(
    path,
    'SELECT row_id, column_name FROM _sirannon_column_versions WHERE table_name = ? ORDER BY row_id, column_name',
    [table],
  )
  const columns: Record<string, string[]> = {}
  for (const row of rows) {
    columns[row.row_id] ??= []
    columns[row.row_id].push(row.column_name)
  }
  return columns
}

describe('rows deleted on a server that accepts device sync', () => {
  it('keeps one entry for each deleted row, every version of each row that exists, and the outcome of late device changes', async () => {
    const { db, path, base } = await serve()
    await db.execute(
      'CREATE TABLE members (team TEXT, person TEXT, role TEXT, PRIMARY KEY (team, person)) WITHOUT ROWID',
    )
    await db.watch('members')
    await db.execute("INSERT INTO notes VALUES (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four')")
    await db.execute(
      "INSERT INTO members VALUES ('a-b', 'c', 'lead'), ('a', 'b-c', 'guest'), (?, ?, 'lead'), (?, ?, 'guest')",
      [TENANT, DEPARTED, TENANT, PRESENT],
    )
    await pause(20)
    const beforeDeletes = encodeHlc(Date.now(), 0, DEVICE)
    await pause(20)
    await db.execute('DELETE FROM notes WHERE id < 3')
    await db.transaction(async tx => {
      await tx.execute('DELETE FROM notes WHERE id = 3')
      await tx.execute("INSERT INTO notes VALUES (3, 'three again')")
    })
    await db.execute("DELETE FROM members WHERE team = 'a-b' OR person = ?", [DEPARTED])
    await changeLogToEmpty(path)

    expect(versionedColumns(path, 'notes')).toEqual({
      1: [''],
      2: [''],
      3: ['', 'body', 'id'],
      4: ['body', 'id'],
    })
    expect(versionedColumns(path, 'members')).toEqual({
      'a-b-c': ['', 'person', 'role', 'team'],
      [`${TENANT}-${DEPARTED}`]: [''],
      [`${TENANT}-${PRESENT}`]: ['person', 'role', 'team'],
    })

    const pushed = await push(
      base,
      wireBatch([
        deviceChange({ id: 1, hlc: beforeDeletes, txId: 'tx-old-1' }),
        deviceChange({ id: 3, hlc: beforeDeletes, txId: 'tx-old-3' }),
        deviceChange({ id: 2, txId: 'tx-new-2' }),
      ]),
    )
    expect([pushed.status, pushed.body]).toEqual([200, { applied: 1, skipped: 2, conflicts: 1 }])
    expect(storedNotes(path)).toEqual([
      { id: 2, body: 'pushed 2' },
      { id: 3, body: 'three again' },
      { id: 4, body: 'four' },
    ])
  })

  it('frees the entries that an earlier release left behind when the database is compacted under writes', async () => {
    const { db, path, base } = await serve()
    const rows = 12_000
    const beforeDeletes = encodeHlc(Date.now(), 0, DEVICE)
    await pause(20)
    await db.execute(
      `WITH RECURSIVE ids(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM ids WHERE id < ${rows})
       INSERT INTO notes SELECT id, 'note ' || id FROM ids`,
    )
    await db.execute('DELETE FROM notes')
    await db.execute("INSERT INTO notes VALUES (1, 'back')")
    await changeLogToEmpty(path)
    writeAroundSirannon(
      path,
      `INSERT OR REPLACE INTO _sirannon_column_versions (table_name, row_id, column_name, hlc, node_id)
       SELECT table_name, row_id, value, ?, node_id FROM _sirannon_column_versions, json_each('["id","body"]')
       WHERE column_name = ''`,
      [beforeDeletes],
    )
    expect(Object.values(versionedColumns(path, 'notes')).flat()).toHaveLength(rows * 3)

    const compaction = db.compact()
    const written: number[] = []
    for (let id = rows + 1; id <= rows + 40; id++) {
      await db.execute("INSERT INTO notes VALUES (?, 'during')", [id])
      written.push(id)
    }
    const { bytesBefore, bytesAfter } = await compaction
    expect(bytesAfter).toBeLessThan(bytesBefore / 2)
    await changeLogToEmpty(path)

    const columns = versionedColumns(path, 'notes')
    expect(columns[1]).toEqual(['', 'body', 'id'])
    for (let id = 2; id <= rows; id++) expect(columns[id]).toEqual([''])
    for (const id of written) expect(columns[id]).toEqual(['body', 'id'])

    const late = await push(base, wireBatch([deviceChange({ id: 2, hlc: beforeDeletes })]))
    expect([late.status, late.body]).toEqual([200, { applied: 0, skipped: 1, conflicts: 0 }])
    expect(storedNotes(path)).toEqual([{ id: 1, body: 'back' }, ...written.map(id => ({ id, body: 'during' }))])
  })
})
