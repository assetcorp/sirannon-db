import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import type { Database } from '../../../core/database.js'
import { captureTriggers, storeEarlierTriggers } from '../../e2e/lib/earlier-triggers.js'
import { execInterceptorDriver } from '../../helpers/fault-drivers/exec-interceptor-driver.js'
import {
  collect,
  createWorkspace,
  PLACEMENTS,
  readRaw,
  type Workspace,
  waitFor,
  waitForCount,
  writeRaw,
} from './harness.js'

const DOCS_DDL = 'CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT, extra)'

const FUNCTIONS: [expression: string, text: string][] = [
  [`json_patch('{"a":1}', '{"b":[2]}')`, '{"a":1,"b":[2]}'],
  ['json_array(1, 2)', '[1,2]'],
  ["json('[]')", '[]'],
  ["json('{}')", '{}'],
  ["json('null')", 'null'],
  ["json('5')", '5'],
  ["json('true')", 'true'],
  [`json('"quoted"')`, '"quoted"'],
  ["json_object('__sirannon_int', '7')", '{"__sirannon_int":"7"}'],
  ["json_object('__sirannon_int', 'abc')", '{"__sirannon_int":"abc"}'],
  ["json_object('__sirannon_blob', 'FF')", '{"__sirannon_blob":"FF"}'],
]

const EARLIER: [expression: string, body: unknown, extra: unknown][] = [
  [`json('{"b": 1.50, "2": [1e3, "]}"], "a": "\\u00e9\\""}')`, ...twice('{"b":1.50,"2":[1e3,"]}"],"a":"\\u00e9\\""}')],
  ['json_array(1, 2)', ...twice('[1,2]')],
  ["json('{}')", ...twice('{}')],
  ["json('true')", ...twice('true')],
  ["json('1.50')", '1.50', 1.5],
  ["json_object('__sirannon_int', 'abc')", ...twice('{"__sirannon_int":"abc"}')],
  ["json_object('__sirannon_blob', 'F')", ...twice('{"__sirannon_blob":"F"}')],
  ["json('null')", null, null],
  ["json_object('__sirannon_int', '7')", 7n, 7n],
  ["'plain'", ...twice('plain')],
]

function twice(value: string): [string, string] {
  return [value, value]
}

let workspace: Workspace

beforeEach(() => {
  workspace = createWorkspace('json-text')
})

afterEach(async () => {
  await workspace.dispose()
})

describe.each(PLACEMENTS)('text from the SQLite JSON functions with $label', placement => {
  it('delivers the text that the table stores for inserts, updates, replacements, and deletes', async () => {
    const db = await workspace.open('docs', { writerWorker: placement.writerWorker }, placement.driver())
    await db.execute(DOCS_DDL)
    await db.watch('docs')
    const seen = collect(db.on('docs'))

    for (const [index, [expression]] of FUNCTIONS.entries()) {
      await db.execute(`INSERT INTO docs VALUES (?, ${expression}, ${expression})`, [index])
    }
    const texts = FUNCTIONS.map(([, text], id) => ({ id, body: text, extra: text }))
    expect(readRaw(workspace.path('docs'), 'SELECT CAST(id AS TEXT) AS id, body, extra FROM docs')).toEqual(
      texts.map(row => ({ ...row, id: String(row.id) })),
    )
    await db.execute("UPDATE docs SET body = json_array(id), extra = 'x'")
    for (const [index, [expression]] of FUNCTIONS.entries()) {
      await db.execute(`INSERT OR REPLACE INTO docs VALUES (?, ${expression}, ${expression})`, [index])
    }
    await db.execute('DELETE FROM docs')
    await waitFor(
      () => seen.events.filter(event => event.type === 'delete').length >= FUNCTIONS.length * 2,
      'every delete',
    )

    const changed = texts.map(({ id }) => ({ id, body: `[${id}]`, extra: 'x' }))
    const inserts = seen.events.filter(event => event.type === 'insert').map(event => event.row)
    const updates = seen.events.filter(event => event.type === 'update')
    const deletes = seen.events.filter(event => event.type === 'delete').map(event => event.oldRow)
    expect(inserts).toEqual([...texts, ...texts])
    expect(updates.map(event => event.oldRow)).toEqual(texts)
    expect(updates.map(event => event.row)).toEqual(changed)
    expect(deletes).toEqual([...changed, ...texts])
    expect(seen.errors).toEqual([])
  })
})

describe('a database whose triggers record the text of a JSON function as JSON', () => {
  it('delivers each array, object, boolean, and number of a text column as the text that the table stores', async () => {
    const db = await workspace.open('earlier')
    const file = workspace.path('earlier')
    await db.execute(DOCS_DDL)
    await db.watch('docs')
    const seen = collect(db.on('docs'))
    storeEarlierTriggers(file)

    for (const [index, [expression]] of EARLIER.entries()) {
      writeRaw(file, `INSERT INTO docs VALUES (${index}, ${expression}, ${expression})`)
    }
    writeRaw(file, "UPDATE docs SET body = 'after' WHERE id = 0")
    await waitForCount(seen, EARLIER.length + 1)

    const rows = EARLIER.map(([, body, extra], id) => ({ id, body, extra }))
    expect(seen.events.slice(0, EARLIER.length).map(event => event.row)).toEqual(rows)
    expect([seen.events[EARLIER.length].oldRow, seen.events[EARLIER.length].row]).toEqual([
      rows[0],
      { ...rows[0], body: 'after' },
    ])
    expect(seen.errors).toEqual([])
  })

  it('records text as a string after a reopen, in tables that nobody watches again', async () => {
    const registry = workspace.registry()
    const file = workspace.path('reopened')
    const db = await registry.open('reopened', file)
    await db.execute(DOCS_DDL)
    await db.execute('CREATE TABLE "keyless" (body TEXT, code TEXT UNIQUE)')
    await db.execute('CREATE TABLE typed (kind TEXT, payload TEXT)')
    await db.execute("CREATE UNIQUE INDEX texts ON typed (CASE kind WHEN 'text' THEN payload ELSE NULL END)")
    for (const table of ['docs', 'keyless', 'typed']) await db.watch(table)
    await registry.close('reopened')
    const expected = captureTriggers(file)
    storeEarlierTriggers(file)
    writeRaw(file, "INSERT INTO docs VALUES (1, json_array(1), 'x')")

    const readOnly = await registry.open('reopened', file, { readOnly: true })
    expect(await readOnly.query('SELECT body FROM docs')).toEqual([{ body: '[1]' }])
    await registry.close('reopened')
    expect(captureTriggers(file)).not.toEqual(expected)

    const reopened = await registry.open('reopened', file)
    expect(captureTriggers(file)).toEqual(expected)
    await reopened.execute('INSERT INTO docs VALUES (2, json_array(2), json_array(2))')
    await reopened.execute("INSERT INTO keyless VALUES (json('{}'), 'a')")
    await reopened.execute("INSERT OR REPLACE INTO keyless VALUES (json('[]'), 'a')")
    await reopened.execute("INSERT INTO typed VALUES ('text', json('null'))")
    const logged = readRaw<{ old_data: string | null; new_data: string | null }>(
      file,
      'SELECT old_data, new_data FROM _sirannon_changes ORDER BY seq',
    ).map(row => [row.old_data, row.new_data].map(image => (image === null ? null : JSON.parse(image))))
    expect(logged).toEqual([
      [null, { id: 1, body: [1], extra: 'x' }],
      [null, { id: 2, body: '[2]', extra: '[2]' }],
      [null, { body: '{}', code: 'a' }],
      [{ body: '{}', code: 'a' }, null],
      [null, { body: '[]', code: 'a' }],
      [null, { kind: 'text', payload: 'null' }],
    ])
  })

  it.each([
    ['a write', (db: Database) => db.execute('INSERT INTO docs VALUES (2, json_array(2), NULL)')],
    [
      'a transaction',
      (db: Database) => db.transaction(tx => tx.execute('INSERT INTO docs VALUES (2, json_array(2), NULL)')),
    ],
    [
      'a migration',
      (db: Database) =>
        db.migrate([{ version: 1, name: 'seed', up: 'INSERT INTO docs VALUES (2, json_array(2), NULL)' }]),
    ],
  ])('replaces the triggers before %s when SQLite refuses the replacement at open', async (_, write) => {
    const file = workspace.path('refused')
    const first = workspace.registry()
    const db = await first.open('refused', file)
    await db.execute(DOCS_DDL)
    await db.watch('docs')
    await first.close('refused')
    const expected = captureTriggers(file)
    storeEarlierTriggers(file)
    const earlier = captureTriggers(file)

    let refusals = 2
    const refusing = execInterceptorDriver(sql => {
      if (!sql.startsWith('CREATE TRIGGER') || refusals === 0) return
      refusals--
      throw new Error('disk I/O error')
    })
    const reopened = await workspace.registry(refusing).open('refused', file)
    expect([refusals, captureTriggers(file)]).toEqual([1, earlier])
    await reopened.execute('CREATE TABLE unrelated (id INTEGER PRIMARY KEY)')
    expect([refusals, captureTriggers(file)]).toEqual([0, earlier])
    await write(reopened)
    expect(captureTriggers(file)).toEqual(expected)
    const [logged] = readRaw<{ new_data: string }>(file, 'SELECT new_data FROM _sirannon_changes')
    expect(JSON.parse(logged.new_data)).toEqual({ id: 2, body: '[2]', extra: null })
  })
})

describe('a change that no JSON parser can read', () => {
  it('is reported once while the changes around it reach the subscriber', async () => {
    const db = await workspace.open('unreadable')
    const file = workspace.path('unreadable')
    await db.execute(DOCS_DDL)
    await db.watch('docs')
    const seen = collect(db.on('docs'))
    const plant = (json: string) =>
      `INSERT INTO _sirannon_changes (table_name, operation, row_id, new_data) VALUES ('docs', 'INSERT', '9', '${json}');`

    writeRaw(
      file,
      `BEGIN IMMEDIATE;
       INSERT INTO docs VALUES (1, 'before', NULL);
       ${plant('{"id":9,')}
       ${plant('[9]')}
       INSERT INTO docs VALUES (2, 'after', NULL);
       COMMIT`,
    )
    await waitForCount(seen, 2)
    await db.execute("INSERT INTO docs VALUES (3, 'later', NULL)")
    await waitForCount(seen, 3)

    expect(seen.events.map(event => event.row.body)).toEqual(['before', 'after', 'later'])
    expect(seen.errors.map(error => [error.name, error.message.includes("table 'docs'")])).toEqual([
      ['UnreadableChangeError', true],
      ['UnreadableChangeError', true],
    ])
  })
})
