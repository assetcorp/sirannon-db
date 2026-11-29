import { describe, expect, it } from 'vitest'
import type { QueryOptions } from '../../core/types.js'
import { waitForPrimary } from './gate-cluster-state.js'
import { dbPathFor, type GateEnvironment, killNode, NODE_A, NODE_B, NODE_C, requireNode } from './gate-environment.js'
import { useFailoverEnvironment } from './gate-lifecycle.js'
import { restartNode, startCluster } from './gate-scenarios.js'
import { describeValue, waitForCondition } from './gate-support.js'
import { readFile } from './sqlite-oracle.js'

const MAJORITY: QueryOptions = { writeConcern: { level: 'majority', timeoutMs: 15_000 } }

const JOURNAL_TRIGGER =
  "CREATE TRIGGER failover_items_journal AFTER INSERT ON failover_items BEGIN INSERT INTO failover_events (item_id, kind, detail) VALUES (NEW.id, 'created', NEW.owner); END"

const SCHEMA_SQL =
  "SELECT type, name, tbl_name, sql FROM sqlite_schema WHERE name NOT LIKE '\\_sirannon%' ESCAPE '\\' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY type, name"

function snapshotOf(environment: GateEnvironment, nodeId: string): string {
  const dbPath = dbPathFor(environment, nodeId)
  return JSON.stringify({
    schema: readFile(dbPath, SCHEMA_SQL),
    items: readFile(dbPath, 'SELECT * FROM failover_items ORDER BY id'),
    journal: readFile(dbPath, 'SELECT * FROM failover_journal ORDER BY id'),
  })
}

async function waitForLevelNodes(environment: GateEnvironment, primaryId: string, others: readonly string[]) {
  const latest: Record<string, string> = {}
  try {
    await waitForCondition(async () => {
      const expected = snapshotOf(environment, primaryId)
      for (const nodeId of others) latest[nodeId] = snapshotOf(environment, nodeId)
      return others.every(nodeId => latest[nodeId] === expected)
    }, 30_000)
  } catch (err: unknown) {
    throw new Error(
      `${others.join(',')} never matched ${primaryId}: ${err instanceof Error ? err.message : String(err)}\nprimary=${snapshotOf(environment, primaryId)}\nlatest=${describeValue(latest)}`,
    )
  }
}

async function insertItem(environment: GateEnvironment, nodeId: string, id: number, columns: string): Promise<void> {
  await waitForCondition(async () => {
    await requireNode(environment, nodeId).execute(
      `INSERT INTO failover_items (${columns}) VALUES (?, ?, ?, ?)`,
      [id, nodeId, id, `item-${id}`],
      MAJORITY,
    )
    return true
  }, 30_000)
}

function journalItemIds(environment: GateEnvironment, nodeId: string): number[] {
  return readFile(dbPathFor(environment, nodeId), 'SELECT item_id FROM failover_journal ORDER BY id').map(row =>
    Number(row.item_id),
  )
}

describe('a replication group whose schema holds a trigger, renames, and a column drop', () => {
  const environment = useFailoverEnvironment()

  it('replays every schema change, writes each journal row once on every node, and keeps the nodes level across a failover', async () => {
    const env = environment()
    await startCluster(env)
    const primary = requireNode(env, NODE_A)

    await primary.execute(JOURNAL_TRIGGER, [], MAJORITY)
    await primary.execute('ALTER TABLE failover_items ADD COLUMN batch TEXT', [], MAJORITY)
    for (const id of [1, 2, 3]) await insertItem(env, NODE_A, id, 'id, owner, value, batch')
    await primary.execute('ALTER TABLE failover_items RENAME COLUMN note TO memo', [], MAJORITY)
    await primary.execute('ALTER TABLE failover_events RENAME TO failover_journal', [], MAJORITY)
    await primary.execute('ALTER TABLE failover_items DROP COLUMN batch', [], MAJORITY)
    for (const id of [4, 5]) await insertItem(env, NODE_A, id, 'id, owner, value, memo')

    expect(journalItemIds(env, NODE_A)).toEqual([1, 2, 3, 4, 5])
    expect(readFile(dbPathFor(env, NODE_A), "SELECT name FROM pragma_table_info('failover_items')")).toEqual([
      { name: 'id' },
      { name: 'owner' },
      { name: 'value' },
      { name: 'memo' },
    ])
    expect(
      readFile(dbPathFor(env, NODE_A), "SELECT sql FROM sqlite_schema WHERE name = 'failover_items_journal'"),
    ).toEqual([
      {
        sql: 'CREATE TRIGGER failover_items_journal AFTER INSERT ON failover_items WHEN NOT EXISTS (SELECT 1 FROM "_sirannon_trigger_silence") BEGIN INSERT INTO "failover_journal" (item_id, kind, detail) VALUES (NEW.id, \'created\', NEW.owner); END',
      },
    ])
    await waitForLevelNodes(env, NODE_A, [NODE_B, NODE_C])

    await killNode(env, NODE_A)
    const promoted = (await waitForPrimary(env, [NODE_B, NODE_C], 30_000)).currentPrimary.nodeId
    const survivor = promoted === NODE_B ? NODE_C : NODE_B
    for (const id of [6, 7]) await insertItem(env, promoted, id, 'id, owner, value, memo')
    await restartNode(env, NODE_A)

    expect(journalItemIds(env, promoted)).toEqual([1, 2, 3, 4, 5, 6, 7])
    await waitForLevelNodes(env, promoted, [survivor, NODE_A])
  })
})
