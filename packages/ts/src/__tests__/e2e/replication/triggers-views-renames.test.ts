import { describe, expect, it } from 'vitest'
import { caughtUp, errorsOf, type Row, readRows, tableRows } from '../lib/replication-scene.js'
import { PRIMARY, REPLICA, ready, sceneForEachTest } from './harness.js'

const handle = sceneForEachTest()

const SCHEMA = [
  'CREATE TABLE orders (id INTEGER PRIMARY KEY, customer TEXT NOT NULL, note TEXT)',
  'CREATE TABLE order_audit (id INTEGER PRIMARY KEY, order_id INTEGER NOT NULL, kind TEXT NOT NULL)',
  'CREATE TABLE order_search (word TEXT NOT NULL, order_id INTEGER NOT NULL)',
  'CREATE TABLE order_tags (tag TEXT NOT NULL, order_id INTEGER NOT NULL)',
]

const SCHEMA_SQL =
  "SELECT type, name, tbl_name, sql FROM sqlite_schema WHERE name NOT LIKE '\\_sirannon%' ESCAPE '\\' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY type, name"

const REFUSED_BY_REPLICATION = [
  'CREATE TRIGGER smuggled AFTER INSERT ON orders BEGIN SELECT 1; END; DROP TABLE orders',
  'CREATE TRIGGER smuggled AFTER INSERT ON orders BEGIN SELECT 1; END; DROP TABLE orders; SELECT CASE WHEN 1 THEN 1 END',
  'CREATE VIEW smuggled AS SELECT 1; DROP TABLE orders',
  'ALTER TABLE orders DROP COLUMN note; DROP TABLE orders',
  'CREATE TRIGGER both_kinds AFTER INSERT ON orders BEGIN INSERT INTO order_audit (order_id, kind) VALUES (NEW.id, 1); INSERT INTO order_search (word, order_id) VALUES (NEW.customer, NEW.id); END',
  'CREATE TABLE copied AS SELECT * FROM orders',
  'CREATE TRIGGER reader AFTER INSERT ON orders BEGIN SELECT readfile(NEW.note); END',
  "CREATE TRIGGER loader AFTER INSERT ON orders BEGIN SELECT load_extension('payload'); END",
]

const REFUSED_BY_QUERY_GUARD = [
  'CREATE TEMP TRIGGER local_only AFTER INSERT ON orders BEGIN SELECT 1; END',
  'CREATE TEMP VIEW local_view AS SELECT 1',
  'CREATE TABLE temp.scratch (id INTEGER)',
  'CREATE VIEW catalog AS SELECT name FROM sqlite_schema',
  'ALTER TABLE orders RENAME TO sqlite_orders',
  'CREATE VIEW leaked AS SELECT * FROM _sirannon_changes',
  'ALTER TABLE orders RENAME TO _sirannon_orders',
  'DROP TRIGGER _sirannon_trg_orders_insert',
  "ATTACH DATABASE 'elsewhere.db' AS elsewhere",
]

async function codeOf(promise: Promise<unknown>): Promise<string | undefined> {
  try {
    await promise
    return undefined
  } catch (err) {
    return (err as { code?: string }).code
  }
}

describe('schema changes that replicas cannot replay safely', () => {
  it('refuses each one, a second statement hidden after a trigger body included, and a watch that splits a trigger across watched and unwatched tables, with no change on any node', async () => {
    const { scene } = handle
    const primary = await scene.primary(PRIMARY, { schema: SCHEMA, watch: ['orders', 'order_audit'] })
    const replica = await scene.replica(REPLICA, { port: primary.port })
    await ready(replica)
    const schemaBefore: Row[] = readRows(primary.dbPath, SCHEMA_SQL)

    const outcomes: [string, string | undefined][] = []
    for (const sql of [...REFUSED_BY_REPLICATION, ...REFUSED_BY_QUERY_GUARD]) {
      outcomes.push([sql, await codeOf(primary.engine.execute(sql))])
    }
    await primary.engine.execute(
      "CREATE TRIGGER orders_index AFTER INSERT ON orders BEGIN INSERT INTO order_search (word, order_id) VALUES (lower(NEW.customer), NEW.id); INSERT INTO order_tags (tag, order_id) VALUES ('new', NEW.id); END",
    )
    const splittingWatch = await primary.tracker.watch(primary.conn, 'order_search').catch((err: unknown) => err)
    await primary.engine.execute("INSERT INTO orders (id, customer) VALUES (1, 'Ama')")

    expect(outcomes).toEqual([
      ...REFUSED_BY_REPLICATION.map(sql => [sql, 'REPLICATION_ERROR']),
      ...REFUSED_BY_QUERY_GUARD.map(sql => [sql, 'FORBIDDEN_SQL']),
    ])
    expect(splittingWatch).toMatchObject({ code: 'CDC_ERROR' })
    expect((splittingWatch as Error).message).toContain("Trigger 'orders_index'")
    await caughtUp(replica, primary)
    for (const node of [primary, replica]) {
      expect(tableRows(node.dbPath, 'orders')).toEqual([{ id: 1, customer: 'Ama', note: null }])
      expect(tableRows(node.dbPath, 'order_search', 'order_id')).toEqual([{ word: 'ama', order_id: 1 }])
      expect(tableRows(node.dbPath, 'order_tags', 'order_id')).toEqual([{ tag: 'new', order_id: 1 }])
    }
    expect(readRows(primary.dbPath, SCHEMA_SQL).filter(row => row.name !== 'orders_index')).toEqual(schemaBefore)
    expect(readRows(replica.dbPath, SCHEMA_SQL)).toEqual(readRows(primary.dbPath, SCHEMA_SQL))
    expect(errorsOf(replica)).toEqual([])
  })
})
