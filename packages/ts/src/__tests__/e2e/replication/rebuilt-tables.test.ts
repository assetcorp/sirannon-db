import { expect, it } from 'vitest'
import type { Migration } from '../../../core/migrations/types.js'
import { rowExpiry } from '../../../row-expiry/index.js'
import { caughtUp, columnNames, errorsOf, readRows, tableRows } from '../lib/replication-scene.js'
import { PRIMARY, REPLICA, ready, sceneForEachTest } from './harness.js'

const handle = sceneForEachTest()

const SESSIONS: Migration = {
  version: 1,
  name: 'sessions',
  up: `CREATE TABLE sessions (id INTEGER PRIMARY KEY, owner TEXT, expires_at INTEGER);
CREATE INDEX sessions_expiry ON sessions (expires_at);
PRAGMA sirannon_expire_rows = 'sessions(expires_at, milliseconds)';`,
}
const COPY_THEN_REPLACE = [
  'CREATE TABLE sessions_new (id INTEGER PRIMARY KEY, owner TEXT NOT NULL, expires_at INTEGER)',
  'INSERT INTO sessions_new SELECT id, owner, expires_at FROM sessions',
  'DROP TABLE sessions',
  'ALTER TABLE sessions_new RENAME TO sessions',
  'CREATE INDEX sessions_expiry ON sessions (expires_at)',
]

function rulesOf(path: string) {
  return readRows(path, 'SELECT table_name, column_name, unit FROM _sirannon_expiry_rules ORDER BY table_name')
}

function versionsOf(path: string) {
  return readRows(
    path,
    'SELECT table_name, row_id, column_name FROM _sirannon_column_versions ORDER BY table_name, row_id, column_name',
  )
}

it('keeps an expiry rule on the primary and its replica when a migration rebuilds the table', async () => {
  const { scene } = handle
  const withExpiry = { registryOptions: { rowExpiry: rowExpiry() } }
  const primary = await scene.primary(PRIMARY, withExpiry)
  const replica = await scene.replica(REPLICA, { port: primary.port, ...withExpiry })
  await ready(replica)
  const expiresAt = Date.now() + 3_600_000
  const migrations: Migration[] = [SESSIONS]
  await primary.db.migrate(migrations)
  await primary.db.execute("INSERT INTO sessions VALUES (1, 'ada', ?)", [expiresAt])

  migrations.push({ version: 2, name: 'in_sql', up: COPY_THEN_REPLACE.join(';\n') })
  await primary.db.migrate(migrations)
  await caughtUp(replica, primary)
  const rule = [{ table_name: 'sessions', column_name: 'expires_at', unit: 'milliseconds' }]
  expect([rulesOf(primary.dbPath), rulesOf(replica.dbPath)]).toEqual([rule, rule])

  migrations.push({
    version: 3,
    name: 'in_a_function',
    up: async tx => {
      for (const statement of COPY_THEN_REPLACE) await tx.execute(statement)
      await tx.execute('ALTER TABLE sessions RENAME COLUMN expires_at TO ends_at')
    },
  })
  await primary.db.migrate(migrations)
  await primary.db.execute("INSERT INTO sessions VALUES (2, 'grace', NULL)")
  await caughtUp(replica, primary)

  const renamed = [{ table_name: 'sessions', column_name: 'ends_at', unit: 'milliseconds' }]
  expect([rulesOf(primary.dbPath), rulesOf(replica.dbPath)]).toEqual([renamed, renamed])
  expect(columnNames(replica.dbPath, 'sessions')).toEqual(['id', 'owner', 'ends_at'])
  expect(tableRows(replica.dbPath, 'sessions')).toEqual([
    { id: 1, owner: 'ada', ends_at: expiresAt },
    { id: 2, owner: 'grace', ends_at: null },
  ])
  const versions = [versionsOf(primary.dbPath), versionsOf(replica.dbPath)]
  expect(versions[0]).toEqual(versions[1])
  expect(new Set(versions[0].map(version => version.table_name))).toEqual(new Set(['sessions']))
  expect(errorsOf(replica)).toEqual([])
})

it.each([
  'ALTER TABLE sessions RENAME TO past',
  'DROP TABLE sessions',
])('keeps an expiry rule on the primary and its replica when a migration catches the failure of a transaction with %s', async undone => {
  const { scene } = handle
  const withExpiry = { registryOptions: { rowExpiry: rowExpiry() } }
  const primary = await scene.primary(PRIMARY, withExpiry)
  const replica = await scene.replica(REPLICA, { port: primary.port, ...withExpiry })
  await ready(replica)
  await primary.db.migrate([SESSIONS])
  const failures: unknown[] = []
  await primary.db.migrate([
    SESSIONS,
    {
      version: 2,
      name: 'recovers',
      up: async tx => {
        const failing = primary.db.transaction(async inner => {
          await inner.execute(undone)
          throw new Error('the caller cancels the change')
        })
        await failing.catch(error => failures.push(error))
        await tx.execute('ALTER TABLE sessions ADD COLUMN note TEXT')
      },
    },
  ])
  await primary.db.execute("INSERT INTO sessions VALUES (1, 'ada', NULL, 'kept')")
  await caughtUp(replica, primary)

  expect(failures).toEqual([new Error('the caller cancels the change')])
  const rule = [{ table_name: 'sessions', column_name: 'expires_at', unit: 'milliseconds' }]
  expect([rulesOf(primary.dbPath), rulesOf(replica.dbPath)]).toEqual([rule, rule])
  expect(tableRows(replica.dbPath, 'sessions')).toEqual([{ id: 1, owner: 'ada', expires_at: null, note: 'kept' }])
  expect(errorsOf(replica)).toEqual([])
})

it('moves an expiry rule with a renamed table on the primary and its replica when a new table takes the old name', async () => {
  const { scene } = handle
  const withExpiry = { registryOptions: { rowExpiry: rowExpiry() } }
  const primary = await scene.primary(PRIMARY, withExpiry)
  const replica = await scene.replica(REPLICA, { port: primary.port, ...withExpiry })
  await ready(replica)
  const expiresAt = Date.now() + 3_600_000
  await primary.db.migrate([SESSIONS])
  await primary.db.execute("INSERT INTO sessions VALUES (1, 'ada', ?)", [expiresAt])
  await primary.db.migrate([
    SESSIONS,
    {
      version: 2,
      name: 'archive',
      up: `ALTER TABLE sessions RENAME TO archive;
CREATE TABLE sessions (id INTEGER PRIMARY KEY, owner TEXT);`,
    },
  ])
  await primary.db.execute("INSERT INTO sessions VALUES (1, 'grace')")
  await primary.db.execute("UPDATE archive SET owner = 'lovelace' WHERE id = 1")
  await caughtUp(replica, primary)

  const moved = [{ table_name: 'archive', column_name: 'expires_at', unit: 'milliseconds' }]
  expect([rulesOf(primary.dbPath), rulesOf(replica.dbPath)]).toEqual([moved, moved])
  expect(tableRows(replica.dbPath, 'archive')).toEqual([{ id: 1, owner: 'lovelace', expires_at: expiresAt }])
  expect(tableRows(replica.dbPath, 'sessions')).toEqual([{ id: 1, owner: 'grace' }])
  expect(versionsOf(replica.dbPath)).toEqual(versionsOf(primary.dbPath))
  expect(errorsOf(replica)).toEqual([])
})
