import { expect, it } from 'vitest'
import type { ConflictResolver } from '../../../core/sync/types.js'
import type { Transaction } from '../../../core/transaction.js'
import { caughtUp, readRows } from '../lib/replication-scene.js'
import { PRIMARY, REPLICA, ready, SECOND_REPLICA, sceneForEachTest } from './harness.js'

const handle = sceneForEachTest()
const majority = { writeConcern: { level: 'majority' as const, timeoutMs: 3000 } }

async function group(schema: string[], watch = ['receipts'], resolver?: ConflictResolver) {
  const primary = await handle.scene.primary(PRIMARY, { schema, watch })
  const options = { port: primary.port, config: { defaultConflictResolver: resolver } }
  const replica = await handle.scene.replica(REPLICA, options)
  const other = await handle.scene.replica(SECOND_REPLICA, options)
  await ready(replica, other)
  return {
    connections: [primary.conn, replica.conn, other.conn],
    primary: primary.engine,
    replica: replica.engine,
    files: async (sql: string) => {
      await Promise.all([caughtUp(replica, primary), caughtUp(other, primary)])
      return [primary, replica, other].map(node => readRows(node.dbPath, sql))
    },
  }
}

it('refuses majority acknowledgement when only part of a transaction reaches the replicas', async () => {
  const { primary, connections, files } = await group([
    'CREATE TABLE receipts (id INTEGER PRIMARY KEY)',
    'CREATE TABLE local_notes (id INTEGER PRIMARY KEY)',
    'CREATE VIEW receipt_entry AS SELECT id FROM receipts',
  ])
  for (const conn of connections) {
    await conn.exec('CREATE TABLE "Écritures" (id INTEGER PRIMARY KEY)')
    await conn.exec('CREATE VIRTUAL TABLE receipt_index USING fts5(body)')
  }
  await expect(primary.execute('INSERT INTO "ÉCRITURES" VALUES (1)', [], majority)).rejects.toMatchObject({
    code: 'WRITE_CONCERN_ERROR',
  })
  expect(await files('SELECT id FROM "Écritures"')).toEqual([[{ id: 1 }], [], []])
  for (const statement of [
    'CREATE TRIGGER enter_receipt INSTEAD OF INSERT ON receipt_entry BEGIN INSERT INTO receipts VALUES (NEW.id); END',
    'CREATE TRIGGER redirect_receipt BEFORE INSERT ON receipts WHEN NEW.id = 4 BEGIN INSERT INTO local_notes VALUES (4); SELECT RAISE(IGNORE); END',
    'CREATE TRIGGER enter_note BEFORE INSERT ON local_notes WHEN NEW.id = 2 BEGIN INSERT INTO receipts SELECT max(id) + 10 FROM receipts; END',
  ])
    await primary.execute(statement)
  await primary.execute(
    "CREATE TRIGGER index_receipt BEFORE INSERT ON receipts WHEN NEW.id = 5 BEGIN INSERT INTO receipt_index(body) VALUES ('indexed'); SELECT RAISE(IGNORE); END",
  )
  await expect(primary.execute('INSERT INTO receipts VALUES (5)', [], majority)).rejects.toMatchObject({
    code: 'WRITE_CONCERN_ERROR',
  })
  expect(await files('SELECT body FROM receipt_index')).toEqual([[{ body: 'indexed' }], [], []])
  await primary.execute('INSERT INTO receipts VALUES (1)', [], majority)
  await primary.execute('DELETE FROM local_notes WHERE id = 1', [], majority)
  await expect(
    primary.transaction(async tx => {
      await tx.execute('INSERT INTO receipts VALUES (2)')
      await tx.execute('INSERT INTO local_notes VALUES (2)')
    }, majority),
  ).rejects.toMatchObject({ code: 'WRITE_CONCERN_ERROR' })
  await expect(primary.execute('INSERT INTO receipts VALUES (4)', [], majority)).rejects.toMatchObject({
    code: 'WRITE_CONCERN_ERROR',
  })
  await primary.transaction(async tx => {
    await expect(tx.execute('INSERT INTO local_notes VALUES (2)')).rejects.toThrow()
    await tx.execute('INSERT INTO receipt_entry VALUES (3)')
  }, majority)
  expect(await files('SELECT id FROM local_notes ORDER BY id')).toEqual([[{ id: 2 }, { id: 4 }], [], []])
  for (const rows of await files('SELECT id FROM receipts ORDER BY id'))
    expect(rows).toEqual([{ id: 1 }, { id: 2 }, { id: 3 }, { id: 12 }])
})

it('copies every row of a capped RETURNING write and refuses majority acknowledgement when one reaches an unwatched table', async () => {
  const { primary, files } = await group([
    'CREATE TABLE receipts (id INTEGER PRIMARY KEY)',
    'CREATE TABLE local_notes (id INTEGER PRIMARY KEY)',
  ])
  const receiptCount = 25
  const capped = await primary.transaction(
    tx =>
      tx.queryWithColumns(
        `INSERT INTO receipts (id) WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ${receiptCount}) SELECT i FROM n RETURNING id`,
        [],
        { maxRows: 2 },
      ),
    majority,
  )
  expect(capped.truncated).toBe('rows')
  expect(capped.rows).toHaveLength(2)
  for (const rows of await files('SELECT count(*) AS n FROM receipts')) expect(rows).toEqual([{ n: receiptCount }])

  const unrecordedWrites: [string, (tx: Transaction, sql: string) => Promise<unknown>][] = [
    ['transaction queryWithColumns', (tx, sql) => tx.queryWithColumns(sql, [], { maxRows: 0 })],
    ['database query inside the callback', (_tx, sql) => primary.database.query(sql)],
    ['database queryWithColumns inside the callback', (_tx, sql) => primary.database.queryWithColumns(sql)],
  ]
  for (const [index, [label, write]] of unrecordedWrites.entries()) {
    await expect(
      primary.transaction(async tx => {
        await write(tx, `INSERT INTO local_notes VALUES (${index + 1}) RETURNING id`)
      }, majority),
      label,
    ).rejects.toMatchObject({ code: 'WRITE_CONCERN_ERROR' })
  }
  expect(await files('SELECT id FROM local_notes ORDER BY id')).toEqual([[{ id: 1 }, { id: 2 }, { id: 3 }], [], []])

  const failingJoins: [string, () => Promise<unknown>][] = [
    [
      'a nested callback that throws',
      () =>
        primary.database.transaction(async () => {
          throw new Error('the nested callback failed')
        }),
    ],
    [
      'a joined write that conflicts',
      () => primary.database.queryWithColumns('INSERT INTO receipts VALUES (1) RETURNING id'),
    ],
  ]
  for (const [index, [label, failingJoin]] of failingJoins.entries()) {
    const noteId = 10 + index
    await expect(
      primary.transaction(async tx => {
        await tx.execute(`INSERT INTO receipts VALUES (${100 + index})`)
        const [unwatched, joined] = await Promise.allSettled([
          tx.queryWithColumns(`INSERT INTO local_notes VALUES (${noteId}) RETURNING id`),
          failingJoin(),
        ])
        expect(unwatched, label).toMatchObject({ status: 'fulfilled', value: { rows: [[noteId]] } })
        expect(joined.status, label).toBe('rejected')
      }, majority),
      label,
    ).rejects.toMatchObject({ code: 'WRITE_CONCERN_ERROR' })
  }
  expect(await files('SELECT id FROM local_notes WHERE id >= 10 ORDER BY id')).toEqual([
    [{ id: 10 }, { id: 11 }],
    [],
    [],
  ])
})

it('keeps every copy in step through hooks, nested callbacks, caught failures, schema changes, and overlapping statements', async () => {
  const { primary, files } = await group([
    'CREATE TABLE receipts (id INTEGER PRIMARY KEY)',
    'CREATE TABLE local_notes (id INTEGER PRIMARY KEY)',
  ])
  const db = primary.database
  const removeHook = db.onBeforeQuery(context => {
    if (context.sql.includes('refused by the hook')) throw new Error('the hook refused it')
  })
  try {
    await primary.transaction(async () => {
      await expect(
        db.transaction(tx =>
          tx.queryWithColumns('INSERT INTO receipts VALUES (1) RETURNING id -- refused by the hook'),
        ),
      ).rejects.toThrow('the hook refused it')
    }, majority)
  } finally {
    removeHook()
  }

  await primary.transaction(async tx => {
    const nested = db.transaction(async inner => {
      await inner.query('SELECT 1')
      await new Promise(resolve => setImmediate(resolve))
      throw new Error('the nested callback failed')
    })
    const outer = tx.queryWithColumns('INSERT INTO receipts VALUES (2) RETURNING id')
    await expect(nested).rejects.toThrow('the nested callback failed')
    expect((await outer).rows).toEqual([[2]])
  }, majority)

  await primary.transaction(async tx => {
    await tx.execute('INSERT INTO receipts VALUES (3)')
    await expect(
      db.queryWithColumns('INSERT OR FAIL INTO receipts VALUES (4), (3) RETURNING id', [], { maxRows: 0 }),
    ).rejects.toThrow(/UNIQUE/)
  }, majority)

  const schemaChanges: ((tx: Transaction) => Promise<unknown>)[] = [
    tx => tx.queryWithColumns('CREATE TABLE copies (id INTEGER)', [], { maxRows: 0 }),
    tx => tx.query('CREATE TABLE copies AS SELECT 1 AS id'),
    tx => tx.queryWithColumns('; /* a leading empty statement */ CREATE TABLE copies AS SELECT 1 AS id'),
    tx => tx.query(';; CREATE TABLE copies (id INTEGER)'),
  ]
  for (const schemaChange of schemaChanges) {
    await expect(primary.transaction(schemaChange, majority)).rejects.toMatchObject({ code: 'REPLICATION_ERROR' })
  }

  await primary.transaction(
    tx =>
      Promise.all([
        tx.queryWithColumns('DELETE FROM local_notes WHERE id = 99 RETURNING id'),
        tx.queryWithColumns('INSERT INTO receipts VALUES (5) RETURNING id'),
        db.queryWithColumns('INSERT INTO receipts VALUES (6) RETURNING id'),
      ]),
    majority,
  )

  const queued: Promise<unknown>[] = []
  await expect(
    primary.transaction(tx => {
      queued.push(
        tx.query('SELECT * FROM missing_receipts'),
        ...[7, 8, 9].map(id => tx.queryWithColumns('INSERT INTO receipts VALUES (?) RETURNING id', [id])),
        db.execute('INSERT INTO receipts VALUES (10)'),
      )
      return Promise.all(queued)
    }, majority),
  ).rejects.toMatchObject({ code: 'QUERY_ERROR' })
  await Promise.allSettled(queued)

  for (const rows of await files('SELECT id FROM receipts ORDER BY id'))
    expect(rows).toEqual([{ id: 2 }, { id: 3 }, { id: 5 }, { id: 6 }])
  expect(await files("SELECT name FROM sqlite_master WHERE name = 'copies'")).toEqual([[], [], []])
})

it('moves a composite key and records the former identity on every node', async () => {
  const resolver: ConflictResolver = {
    resolve(ctx) {
      if (ctx.remoteChange.operation === 'update' && ctx.rowId === 'Final-2.0' && ctx.localHlc)
        return { action: 'keep_local' }
      if (ctx.remoteChange.operation === 'delete' && ctx.rowId === 'Final-2.0')
        return { action: 'merge', mergedData: { amount: 7 } }
      return { action: 'accept_remote' }
    },
  }
  const { primary, files } = await group(
    [
      'CREATE TABLE receipts (account TEXT, number REAL, amount INTEGER, PRIMARY KEY (account COLLATE NOCASE, number) ON CONFLICT REPLACE)',
      'CREATE TABLE balances (account TEXT, amount INTEGER, PRIMARY KEY (account COLLATE BINARY, account COLLATE NOCASE) ON CONFLICT REPLACE)',
    ],
    ['receipts', 'balances'],
    resolver,
  )
  await primary.execute("INSERT INTO receipts VALUES ('draft', 1, 5)", [], majority)
  await primary.execute("UPDATE receipts SET account = 'Final', number = 2, amount = 6", [], majority)
  for (const rows of await files('SELECT * FROM receipts'))
    expect(rows).toEqual([{ account: 'Final', number: 2, amount: 6 }])
  for (const rows of await files(
    "SELECT row_id FROM _sirannon_column_versions WHERE table_name = 'receipts' AND column_name = ''",
  ))
    expect(rows).toEqual([{ row_id: 'draft-1.0' }])
  await primary.execute('DELETE FROM receipts', [], majority)
  expect(await files('SELECT amount FROM receipts')).toEqual([[], [{ amount: 7 }], [{ amount: 7 }]])
  await primary.execute("INSERT INTO receipts VALUES ('credit', 1, 8)", [], majority)
  await primary.execute("UPDATE receipts SET account = 'final', number = 2 WHERE account = 'credit'", [], majority)
  const retained = [
    { account: 'credit', number: 1, amount: 8 },
    { account: 'Final', number: 2, amount: 7 },
  ]
  expect(await files('SELECT * FROM receipts ORDER BY account COLLATE NOCASE')).toEqual([
    [{ account: 'final', number: 2, amount: 8 }],
    retained,
    retained,
  ])
  await primary.execute("INSERT INTO balances VALUES ('Final', 30), ('final', 10), ('draft', 20)", [], majority)
  await primary.execute("UPDATE balances SET account = 'final' WHERE account = 'draft'", [], majority)
  for (const rows of await files('SELECT * FROM balances ORDER BY account COLLATE BINARY')) {
    expect(rows).toEqual([
      { account: 'Final', amount: 30 },
      { account: 'final', amount: 20 },
    ])
  }
})

it('uses the renamed primary key on every copy without restarting a receiver', async () => {
  const { primary, files } = await group(['CREATE TABLE receipts (id INTEGER PRIMARY KEY, amount INTEGER)'])
  await primary.execute('INSERT INTO receipts VALUES (61, 5)', [], majority)
  await primary.transaction(async tx => {
    await tx.execute('UPDATE receipts SET id = 62 WHERE id = 61')
    await tx.execute('ALTER TABLE receipts RENAME COLUMN id TO receipt_number')
  }, majority)
  for (const rows of await files(
    "SELECT row_id FROM _sirannon_column_versions WHERE table_name = 'receipts' AND column_name = ''",
  ))
    expect(rows).toEqual([{ row_id: '61' }])
  await primary.execute('UPDATE receipts SET amount = 6 WHERE receipt_number = 62', [], majority)
  for (const rows of await files('SELECT * FROM receipts')) expect(rows).toEqual([{ receipt_number: 62, amount: 6 }])
})

it('keeps the versions of each row on every copy when a column and its table change their names', async () => {
  const { primary, files } = await group([
    'CREATE TABLE receipts (id INTEGER PRIMARY KEY, amount INTEGER, label TEXT, draft INTEGER)',
  ])
  await primary.execute("INSERT INTO receipts VALUES (1, 5, 'first', 1), (2, 6, 'second', 1)", [], majority)
  await primary.execute("UPDATE receipts SET label = 'final' WHERE id = 1", [], majority)
  await primary.execute('UPDATE receipts SET draft = 0 WHERE id = 1', [], majority)
  await primary.execute('UPDATE receipts SET amount = 7 WHERE id = 2', [], majority)
  const [inserted, labelled, redrafted, repriced] = (
    await files("SELECT hlc FROM _sirannon_changes WHERE operation != 'ddl' GROUP BY hlc ORDER BY hlc")
  )[0].map(row => row.hlc)

  await primary.transaction(async tx => {
    await tx.execute('ALTER TABLE receipts RENAME COLUMN label TO title')
    await tx.execute('ALTER TABLE receipts DROP COLUMN draft')
    await tx.execute('ALTER TABLE receipts RENAME TO invoices')
  }, majority)
  const versions = await files(
    `SELECT table_name || ' ' || row_id AS row, json_group_object(column_name, hlc) AS columns
     FROM _sirannon_column_versions GROUP BY 1 ORDER BY 1`,
  )
  const [onPrimary, ...onReplicas] = versions.map(rows =>
    rows.map(({ row, columns }) => [row, JSON.parse(`${columns}`)]),
  )
  expect(onPrimary).toEqual([
    ['invoices 1', { id: inserted, amount: inserted, title: labelled }],
    ['invoices 2', { id: inserted, amount: repriced, title: inserted }],
  ])
  for (const onReplica of onReplicas)
    expect(onReplica).toEqual([
      ['invoices 1', { id: redrafted, amount: redrafted, title: redrafted }],
      ['invoices 2', { id: repriced, amount: repriced, title: repriced }],
    ])
  await primary.execute("UPDATE invoices SET title = 'paid' WHERE id = 1", [], majority)
  for (const rows of await files('SELECT * FROM invoices ORDER BY id'))
    expect(rows).toEqual([
      { id: 1, amount: 5, title: 'paid' },
      { id: 2, amount: 7, title: 'second' },
    ])
})

it('preserves implicit rowids through inserts, updates, and deletes on every copy', async () => {
  const { primary, files } = await group([
    'CREATE TABLE receipts (rowid TEXT, label TEXT)',
    "INSERT INTO receipts (_rowid_, rowid, label) VALUES (19, 'source', 'seed')",
  ])
  for (const rows of await files('SELECT _rowid_ AS id, rowid FROM receipts'))
    expect(rows).toEqual([{ id: 19, rowid: 'source' }])
  const id = 9007199254740993n
  await primary.execute("INSERT INTO receipts (_rowid_, rowid, label) VALUES (?, 'invoice', 'draft')", [id], majority)
  await primary.execute("UPDATE receipts SET label = 'final' WHERE _rowid_ = ?", [id], majority)
  for (const rows of await files("SELECT _rowid_ AS id, rowid, label FROM receipts WHERE label = 'final'"))
    expect(rows).toEqual([{ id, rowid: 'invoice', label: 'final' }])
  await primary.execute('DELETE FROM receipts WHERE _rowid_ = ?', [id], majority)
  for (const rows of await files('SELECT _rowid_ AS id FROM receipts')) expect(rows).toEqual([{ id: 19 }])
})

it('forwards a recursive insert through a replica and commits its rows on every copy', async () => {
  const { replica, files } = await group(['CREATE TABLE receipts (number INTEGER PRIMARY KEY)'])
  await replica.execute(
    ';WITH RECURSIVE numbers(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM numbers WHERE n < 2) INSERT INTO receipts SELECT n FROM numbers',
    [],
    majority,
  )
  for (const rows of await files('SELECT number FROM receipts ORDER BY number'))
    expect(rows).toEqual([{ number: 1 }, { number: 2 }])
})
