import { expect, it } from 'vitest'
import { readRows } from '../lib/replication-scene.js'
import { PRIMARY, REPLICA, ready, SECOND_REPLICA, sceneForEachTest } from './harness.js'

const handle = sceneForEachTest()
const majority = { writeConcern: { level: 'majority' as const, timeoutMs: 3000 } }

async function group(schema: string[], watch = ['receipts']) {
  const primary = await handle.scene.primary(PRIMARY, { schema, watch })
  const replica = await handle.scene.replica(REPLICA, { port: primary.port })
  const other = await handle.scene.replica(SECOND_REPLICA, { port: primary.port })
  await ready(replica, other)
  return {
    primary: primary.engine,
    replica: replica.engine,
    files: (sql: string) => [primary, replica, other].map(node => readRows(node.dbPath, sql)),
  }
}

it('refuses majority acknowledgement when only part of a transaction reaches the replicas', async () => {
  const { primary, files } = await group([
    'CREATE TABLE receipts (id INTEGER PRIMARY KEY)',
    'CREATE TABLE local_notes (id INTEGER PRIMARY KEY)',
  ])
  await primary.execute('INSERT INTO receipts VALUES (1)', [], majority)
  await primary.execute('DELETE FROM local_notes WHERE id = 1', [], majority)
  await expect(
    primary.transaction(async tx => {
      await tx.execute('INSERT INTO receipts VALUES (2)')
      await tx.execute('INSERT INTO local_notes VALUES (2)')
    }, majority),
  ).rejects.toMatchObject({ code: 'WRITE_CONCERN_ERROR' })
  await primary.execute('INSERT INTO receipts VALUES (3)', [], majority)
  expect(files('SELECT id FROM local_notes')).toEqual([[{ id: 2 }], [], []])
  for (const rows of files('SELECT id FROM receipts ORDER BY id'))
    expect(rows).toEqual([{ id: 1 }, { id: 2 }, { id: 3 }])
})

it('moves a composite key and records the former identity on every node', async () => {
  const { primary, files } = await group([
    'CREATE TABLE receipts (account TEXT, number INTEGER, amount INTEGER, PRIMARY KEY (account, number))',
  ])
  await primary.execute("INSERT INTO receipts VALUES ('draft', 1, 5)", [], majority)
  await primary.execute("UPDATE receipts SET account = 'final', number = 2, amount = 6", [], majority)
  for (const rows of files('SELECT * FROM receipts')) expect(rows).toEqual([{ account: 'final', number: 2, amount: 6 }])
  for (const rows of files(
    "SELECT row_id FROM _sirannon_column_versions WHERE table_name = 'receipts' AND column_name = ''",
  ))
    expect(rows).toEqual([{ row_id: 'draft-1' }])
})

it('uses the renamed primary key on every copy without restarting a receiver', async () => {
  const { primary, files } = await group(['CREATE TABLE receipts (id INTEGER PRIMARY KEY, amount INTEGER)'])
  await primary.execute('INSERT INTO receipts VALUES (61, 5)', [], majority)
  await primary.execute('ALTER TABLE receipts RENAME COLUMN id TO receipt_number', [], majority)
  await primary.execute('UPDATE receipts SET amount = 6 WHERE receipt_number = 61', [], majority)
  for (const rows of files('SELECT * FROM receipts')) expect(rows).toEqual([{ receipt_number: 61, amount: 6 }])
})

it('preserves implicit rowids through inserts, updates, and deletes on every copy', async () => {
  const { primary, files } = await group(['CREATE TABLE receipts (label TEXT)'])
  const id = 9007199254740993n
  await primary.execute("INSERT INTO receipts (rowid, label) VALUES (?, 'draft')", [id], majority)
  await primary.execute("UPDATE receipts SET label = 'final' WHERE rowid = ?", [id], majority)
  for (const rows of files('SELECT rowid, label FROM receipts')) expect(rows).toEqual([{ rowid: id, label: 'final' }])
  await primary.execute('DELETE FROM receipts WHERE rowid = ?', [id], majority)
  expect(files('SELECT rowid FROM receipts')).toEqual([[], [], []])
})

it('forwards a recursive insert through a replica and commits its rows on every copy', async () => {
  const { replica, files } = await group(['CREATE TABLE receipts (number INTEGER PRIMARY KEY)'])
  await replica.execute(
    'WITH RECURSIVE numbers(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM numbers WHERE n < 2) INSERT INTO receipts SELECT n FROM numbers',
    [],
    majority,
  )
  for (const rows of files('SELECT number FROM receipts ORDER BY number'))
    expect(rows).toEqual([{ number: 1 }, { number: 2 }])
})
