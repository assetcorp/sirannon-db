import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import type { Database } from '../../../core/database.js'
import type { Migration } from '../../../core/migrations/types.js'
import { Sirannon } from '../../../core/sirannon.js'
import { betterSqlite3 } from '../../../drivers/better-sqlite3/index.js'
import { rowExpiry } from '../../../row-expiry/index.js'
import { createWorkspace, readRaw, type Workspace, waitFor, writeRaw } from '../change-capture/harness.js'

const SESSIONS: Migration = {
  version: 1,
  name: 'sessions',
  up: `CREATE TABLE sessions (id INTEGER PRIMARY KEY, owner TEXT, expires_at INTEGER);
CREATE TABLE owners (id INTEGER PRIMARY KEY, owner TEXT);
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
const RENAME_THEN_COPY = [
  'ALTER TABLE sessions RENAME TO sessions_old',
  'CREATE TABLE sessions (id INTEGER PRIMARY KEY, owner TEXT NOT NULL, expires_at INTEGER)',
  'INSERT INTO sessions SELECT id, owner, expires_at FROM sessions_old',
  'DROP TABLE sessions_old',
  'CREATE INDEX sessions_expiry ON sessions (expires_at)',
]
const RENAME_EXPIRY_COLUMN = 'ALTER TABLE sessions RENAME COLUMN expires_at TO ends_at'

let workspace: Workspace
let registries: Sirannon[]

beforeEach(() => {
  workspace = createWorkspace('rebuilt-tables')
  registries = []
})

afterEach(async () => {
  for (const registry of registries) await registry.shutdown().catch(() => {})
  await workspace.dispose()
})

async function openWithExpiry(name: string): Promise<Database> {
  const registry = new Sirannon({ driver: betterSqlite3(), rowExpiry: rowExpiry() })
  registries.push(registry)
  return registry.open(name, workspace.path(name))
}

function rulesOf(name: string): string[] {
  return readRaw<{ rule: string }>(
    workspace.path(name),
    "SELECT table_name || '(' || column_name || ', ' || unit || ')' AS rule FROM _sirannon_expiry_rules ORDER BY 1",
  ).map(row => row.rule)
}

function loggedTables(name: string): string[] {
  return readRaw<{ entry: string }>(
    workspace.path(name),
    "SELECT table_name || ' ' || row_id AS entry FROM _sirannon_changes ORDER BY seq",
  ).map(row => row.entry)
}

const forms: [string, (statements: string[]) => Migration['up']][] = [
  ['a string', statements => statements.join(';\n')],
  [
    'a function',
    statements => async tx => {
      for (const statement of statements) await tx.execute(statement)
    },
  ],
]

describe.each(forms)('a table with an expiry rule that %s migration rebuilds', (_form, migrationOf) => {
  it.each([
    ['copies the rows first', COPY_THEN_REPLACE],
    ['renames the table first', RENAME_THEN_COPY],
  ])('keeps its rule under the new name of the expiry column when the migration %s', async (_order, rebuild) => {
    const first = await openWithExpiry('sessions')
    await first.migrate([SESSIONS])
    const rebuilt = { version: 2, name: 'rebuild', up: migrationOf([...rebuild, RENAME_EXPIRY_COLUMN]) }
    await first.migrate([SESSIONS, rebuilt])
    expect(rulesOf('sessions')).toEqual(['sessions(ends_at, milliseconds)'])
    await registries.pop()?.shutdown()

    const expired = Date.now() - 1_000
    writeRaw(workspace.path('sessions'), "INSERT INTO sessions VALUES (1, 'ada', ?), (2, 'ada', NULL)", [expired])
    const reopened = await openWithExpiry('sessions')
    await reopened.migrate([SESSIONS, rebuilt, { version: 3, name: 'later', up: 'CREATE TABLE later (id INTEGER)' }])
    const remaining = () => readRaw<{ id: bigint }>(workspace.path('sessions'), 'SELECT id FROM sessions')
    await waitFor(() => remaining().length === 1, 'the sweep to delete the expired session')
    expect(remaining()).toEqual([{ id: 2n }])
  })

  it('leaves no rule behind when the migration drops the table or rebuilds it without the expiry column', async () => {
    const db = await openWithExpiry('dropped')
    await db.migrate([
      SESSIONS,
      { version: 2, name: 'drop', up: migrationOf(['ALTER TABLE sessions RENAME TO old', 'DROP TABLE old']) },
    ])
    expect(rulesOf('dropped')).toEqual([])

    const other = await openWithExpiry('without-column')
    await other.migrate([
      SESSIONS,
      {
        version: 2,
        name: 'permanent_sessions',
        up: migrationOf([
          'CREATE TABLE sessions_new (id INTEGER PRIMARY KEY)',
          'DROP TABLE sessions',
          'ALTER TABLE sessions_new RENAME TO sessions',
        ]),
      },
    ])
    expect(rulesOf('without-column')).toEqual([])
  })

  it.each([
    [
      'follow a renamed table when the migration creates another table under its old name',
      ['ALTER TABLE sessions RENAME TO past', 'CREATE TABLE sessions (id INTEGER PRIMARY KEY, expires_at INTEGER)'],
      ['past(expires_at, milliseconds)'],
      ['past 7', 'sessions 7'],
    ],
    [
      'follow a renamed table when an existing table takes its old name',
      [
        'CREATE TABLE IF NOT EXISTS owners (id INTEGER)',
        'ALTER TABLE sessions RENAME TO past',
        'ALTER TABLE owners RENAME TO sessions',
      ],
      ['past(expires_at, milliseconds)'],
      ['past 7'],
    ],
    [
      'move to the existing table that takes the place of a dropped table',
      [
        'ALTER TABLE owners ADD COLUMN expires_at INTEGER',
        'ALTER TABLE sessions RENAME TO past',
        'ALTER TABLE owners RENAME TO sessions',
        'DROP TABLE past',
      ],
      ['sessions(expires_at, milliseconds)'],
      ['sessions 7'],
    ],
    [
      'stay with a table that the migration rebuilds through a name with a hyphen, reusing the name of the index',
      [
        'ALTER TABLE sessions RENAME TO "sessions-old"',
        'CREATE TABLE sessions (id INTEGER PRIMARY KEY, expires_at INTEGER)',
        'DROP INDEX sessions_expiry',
        'CREATE INDEX sessions_expiry ON sessions (expires_at)',
        'DROP TABLE "sessions-old"',
      ],
      ['sessions(expires_at, milliseconds)'],
      ['sessions 7'],
    ],
  ])('has its rule and its change capture %s', async (_case, statements, rules, logged) => {
    const db = await openWithExpiry('moved')
    await db.migrate([SESSIONS])
    await db.watch('sessions')
    await db.migrate([SESSIONS, { version: 2, name: 'move', up: migrationOf(statements) }])
    expect(rulesOf('moved')).toEqual(rules)

    const tables = readRaw<{ name: string }>(
      workspace.path('moved'),
      "SELECT name FROM sqlite_master WHERE name IN ('past', 'sessions') ORDER BY name",
    )
    for (const { name } of tables) await db.execute(`INSERT INTO ${name} (id) VALUES (7)`)
    expect(loggedTables('moved')).toEqual(logged)
  })

  it.each([
    ['a renamed table', ['ALTER TABLE sessions RENAME TO past', "DROP INDEX 'sessions_expiry'"]],
    ['a renamed expiry column', [RENAME_EXPIRY_COLUMN, 'DROP INDEX sessions_expiry']],
    [
      'a renamed table that stays beside its replacement',
      [
        'ALTER TABLE sessions RENAME TO past',
        'CREATE TABLE sessions (id INTEGER PRIMARY KEY, expires_at INTEGER)',
        'DROP INDEX sessions_expiry',
      ],
    ],
    [
      'a renamed table that an earlier CREATE TABLE IF NOT EXISTS leaves unchanged',
      [
        'CREATE TABLE IF NOT EXISTS sessions (id INTEGER)',
        'ALTER TABLE sessions RENAME TO past',
        'CREATE TABLE sessions (id INTEGER PRIMARY KEY, expires_at INTEGER)',
        'DROP INDEX sessions_expiry',
      ],
    ],
  ])('refuses to drop the last index that the rule of %s uses', async (_case, statements) => {
    const db = await openWithExpiry('index')
    await db.migrate([SESSIONS])
    const refused = db.migrate([SESSIONS, { version: 2, name: 'drop_index', up: migrationOf(statements) }])
    await expect(refused).rejects.toThrow(/'sessions_expiry' is the last index that the expiry rule/)
    expect(rulesOf('index')).toEqual(['sessions(expires_at, milliseconds)'])
  })
})

describe('a schema change that SQLite never commits', () => {
  const loggedImages = (name: string) =>
    readRaw<{ image: string }>(
      workspace.path(name),
      'SELECT new_data AS image FROM _sirannon_changes ORDER BY seq',
    ).map(row => JSON.parse(row.image))

  it.each([
    'DROP TABLE sessions',
    'ALTER TABLE sessions RENAME TO past',
  ])('leaves the rule and the change capture of its table in place when %s has an empty batch', async statement => {
    const db = await openWithExpiry('empty')
    await db.migrate([SESSIONS])
    await db.watch('sessions')
    expect(await db.executeBatch(statement, [])).toEqual([])
    expect(await db.transaction(tx => tx.executeBatch(statement, []))).toEqual([])
    expect(rulesOf('empty')).toEqual(['sessions(expires_at, milliseconds)'])

    await db.execute('ALTER TABLE sessions ADD COLUMN note TEXT')
    await db.execute("INSERT INTO sessions (id, note) VALUES (1, 'kept')")
    expect(loggedImages('empty')).toEqual([{ id: 1, owner: null, expires_at: null, note: 'kept' }])
  })

  it('leaves the change capture of its table in place when its transaction calls migrate and rolls back', async () => {
    const db = await openWithExpiry('rolled-back')
    await db.migrate([SESSIONS])
    await db.watch('sessions')
    const later = { version: 2, name: 'later', up: 'CREATE TABLE later (id INTEGER)' }
    const refused = db.transaction(async tx => {
      await tx.execute('ALTER TABLE sessions RENAME TO past')
      await db.migrate([SESSIONS, later])
    })
    await expect(refused).rejects.toThrow()
    expect(rulesOf('rolled-back')).toEqual(['sessions(expires_at, milliseconds)'])

    await db.execute('ALTER TABLE sessions ADD COLUMN note TEXT')
    await db.execute("INSERT INTO sessions (id, note) VALUES (1, 'kept')")
    expect(loggedImages('rolled-back')).toEqual([{ id: 1, owner: null, expires_at: null, note: 'kept' }])
  })
})

describe('the records of two tables in one migration', () => {
  it('follow a pragma in the middle of a rebuild', async () => {
    const db = await openWithExpiry('pragma')
    await db.migrate([
      SESSIONS,
      {
        version: 2,
        name: 'rebuild_around_pragmas',
        up: `DROP TABLE sessions;
CREATE TABLE tokens (id INTEGER PRIMARY KEY, until INTEGER);
CREATE INDEX tokens_until ON tokens (until);
PRAGMA sirannon_expire_rows = 'tokens(until, seconds)';
CREATE TABLE sessions (id INTEGER PRIMARY KEY, expires_at INTEGER);
CREATE INDEX sessions_expiry ON sessions (expires_at);
ALTER TABLE tokens RENAME TO grants;`,
      },
    ])
    expect(rulesOf('pragma')).toEqual(['grants(until, seconds)', 'sessions(expires_at, milliseconds)'])
  })

  it('capture the writes of a renamed table and of its new replacement, and leave out those of an older replacement', async () => {
    const steps = {
      replaced: ['ALTER TABLE sessions RENAME TO archive', 'ALTER TABLE owners RENAME TO sessions'],
      archived: [
        'ALTER TABLE sessions RENAME TO archive',
        'CREATE TABLE sessions (id INTEGER PRIMARY KEY, owner TEXT)',
        'INSERT INTO sessions SELECT id, owner FROM archive',
      ],
    }
    for (const [name, statements] of Object.entries(steps)) {
      const db = await openWithExpiry(name)
      await db.migrate([{ ...SESSIONS, up: `${SESSIONS.up}`.replace(/PRAGMA.*;/, '') }])
      await db.watch('sessions')
      await db.execute("INSERT INTO sessions (id, owner) VALUES (1, 'ada')")
      await db.execute("INSERT INTO owners (id, owner) VALUES (1, 'grace')")
      await db.migrate([SESSIONS, { version: 2, name, up: statements.join('; ') }].slice(1))
      await db.execute('UPDATE archive SET id = 2')
      await db.execute('UPDATE sessions SET id = 3')
      await db.execute('ALTER TABLE sessions ADD COLUMN note TEXT')
      await db.execute('UPDATE archive SET id = 4')
      await db.execute('UPDATE sessions SET id = 5')
    }
    expect(loggedTables('replaced')).toEqual(['sessions 1', 'archive 2', 'archive 4'])
    expect(loggedTables('archived')).toEqual(['sessions 1', 'archive 2', 'sessions 3', 'archive 4', 'sessions 5'])
  })
})
