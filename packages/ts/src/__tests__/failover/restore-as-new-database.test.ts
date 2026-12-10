import { copyFileSync, mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import BetterSqlite3 from 'better-sqlite3'
import { describe, expect, it } from 'vitest'
import { restoreBackup } from '../../backup/index.js'
import { Sirannon } from '../../core/sirannon.js'
import { testDriver } from '../helpers/test-driver.js'
import { directoryDestination } from './directory-destination.js'
import { waitForIdenticalFiles, waitForItemsOnDisk } from './gate-assertions.js'
import { backupStatusOf, triggerBackup } from './gate-backups.js'
import { waitForGroup, waitForInSyncSet, waitForPrimary } from './gate-cluster-state.js'
import {
  backupDirectoryFor,
  beginScenario,
  CLUSTER_ID,
  dbPathFor,
  type GateEnvironment,
  GROUP_ID,
  killNode,
  NODE_A,
  NODE_B,
  NODE_C,
  NODE_IDS,
  requireNode,
} from './gate-environment.js'
import { useFailoverEnvironment } from './gate-lifecycle.js'
import { itemRow, writeItemMajority } from './gate-public-api.js'
import { restartNode, startCluster } from './gate-scenarios.js'
import { waitForCondition } from './gate-support.js'
import { type ItemRow, readItems } from './sqlite-oracle.js'

const SOURCE_MIGRATIONS = [
  {
    version: 1,
    name: 'create_failover_tables',
    up: `CREATE TABLE failover_items (id INTEGER PRIMARY KEY, owner TEXT NOT NULL, value INTEGER NOT NULL, note TEXT);
         CREATE TABLE failover_events (id INTEGER PRIMARY KEY, item_id INTEGER NOT NULL, kind TEXT NOT NULL,
           detail TEXT NOT NULL, FOREIGN KEY (item_id) REFERENCES failover_items(id))`,
  },
  { version: 2, name: 'index_items_by_owner', up: 'CREATE INDEX failover_items_by_owner ON failover_items (owner)' },
]
const SETTINGS_KEPT_IN_A_NEW_DATABASE = new Set(['encryption_key_id', 'encryption_changed_at'])
const TABLES_KEPT_IN_A_NEW_DATABASE = ['_sirannon_meta', '_sirannon_migrations']

interface RestoredSource {
  sourcePath: string
  restoredPath: string
  restoredItems: ItemRow[]
}

async function applySourceMigrations(env: GateEnvironment): Promise<void> {
  const sirannon = new Sirannon({ driver: testDriver })
  try {
    const db = await sirannon.open('restore-source', dbPathFor(env, NODE_A))
    await db.migrate(SOURCE_MIGRATIONS)
    await db.close()
  } finally {
    await sirannon.shutdown()
  }
}

async function backUpOnce(env: GateEnvironment, liveNodeIds: readonly string[]): Promise<string> {
  for (const nodeId of liveNodeIds) await triggerBackup(env, nodeId)
  let backedUpBy: string | undefined
  await waitForCondition(async () => {
    const statuses = await Promise.all(
      liveNodeIds.map(async nodeId => [nodeId, await backupStatusOf(env, nodeId)] as const),
    )
    if (statuses.some(([, status]) => status.running)) return false
    backedUpBy = statuses.find(([, status]) => (status.lastRun?.finishedAt ?? 0) > 0)?.[0]
    return backedUpBy !== undefined
  }, 30_000)
  if (backedUpBy === undefined) throw new Error('No node of the group finished a backup')
  return backedUpBy
}

async function restoreFromReplicatedGroup(env: GateEnvironment, restoredDir: string): Promise<RestoredSource> {
  await applySourceMigrations(env)
  await startCluster(env, { everyNode: { backups: true } })
  for (let id = 1; id <= 4; id++) {
    await writeItemMajority(requireNode(env, NODE_A), itemRow(id, NODE_A, `written-in-the-source-group-${id}`))
  }
  await waitForInSyncSet(env, NODE_IDS, 15_000)
  for (const nodeId of [NODE_B, NODE_C]) {
    await env.coordinator.updateNodeMaintenance({ clusterId: CLUSTER_ID, groupId: GROUP_ID, nodeId, draining: true })
  }
  await waitForGroup(
    env,
    group => group.drainingNodeIds.includes(NODE_B) && group.drainingNodeIds.includes(NODE_C),
    5_000,
    'both replicas draining, so that the primary takes the backup',
  )
  const backedUpBy = await backUpOnce(env, NODE_IDS)
  expect(backedUpBy).toBe(NODE_A)
  const restoredPath = join(restoredDir, 'restored.db')
  await restoreBackup({
    destination: directoryDestination(backupDirectoryFor(env)),
    driver: testDriver,
    destPath: restoredPath,
    asNewDatabase: true,
  })
  return { sourcePath: dbPathFor(env, backedUpBy), restoredPath, restoredItems: readItems(restoredPath) }
}

function withFile<T>(path: string, read: (db: BetterSqlite3.Database) => T): T {
  const db = new BetterSqlite3(path, { readonly: true, fileMustExist: true })
  try {
    return read(db)
  } finally {
    db.close()
  }
}

function applicationSchema(db: BetterSqlite3.Database): unknown[] {
  return db
    .prepare(
      `SELECT type, name, tbl_name, sql FROM sqlite_schema
       WHERE name NOT LIKE '\\_sirannon%' ESCAPE '\\' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\'
         AND tbl_name NOT LIKE '\\_sirannon%' ESCAPE '\\'
       ORDER BY type, name`,
    )
    .all()
}

function sirannonObjects(db: BetterSqlite3.Database): Array<{ type: string; name: string }> {
  return db
    .prepare(`SELECT type, name FROM sqlite_schema WHERE name LIKE '\\_sirannon%' ESCAPE '\\' ORDER BY name`)
    .all() as Array<{ type: string; name: string }>
}

function fileContents(db: BetterSqlite3.Database) {
  return {
    schema: applicationSchema(db),
    items: db.prepare('SELECT * FROM failover_items ORDER BY id').all(),
    events: db.prepare('SELECT * FROM failover_events ORDER BY id').all(),
    migrations: db.prepare('SELECT version, name, checksum FROM _sirannon_migrations ORDER BY version').all(),
  }
}

function settingKeys(db: BetterSqlite3.Database): string[] {
  return (db.prepare('SELECT key FROM _sirannon_meta ORDER BY key').all() as Array<{ key: string }>).map(row => row.key)
}

describe('restoring the backup of a replicated group as a new database', () => {
  const environment = useFailoverEnvironment()

  it('keeps the rows, schema, and applied migrations of the source and drops every trace of its replication', async () => {
    const env = environment()
    const restoredDir = mkdtempSync(join(tmpdir(), 'sirannon-restored-'))
    try {
      const { sourcePath, restoredPath } = await restoreFromReplicatedGroup(env, restoredDir)

      const source = withFile(sourcePath, db => ({
        contents: fileContents(db),
        objects: sirannonObjects(db).map(object => object.name),
        settings: settingKeys(db),
      }))
      expect(source.contents.migrations).toHaveLength(SOURCE_MIGRATIONS.length)
      expect(source.contents.items).toHaveLength(4)
      expect(source.objects).toContain('_sirannon_changes')
      expect(source.settings.some(key => !SETTINGS_KEPT_IN_A_NEW_DATABASE.has(key))).toBe(true)

      withFile(restoredPath, db => {
        expect(db.pragma('integrity_check', { simple: true })).toBe('ok')
        expect(fileContents(db)).toEqual(source.contents)
        expect(sirannonObjects(db)).toEqual(TABLES_KEPT_IN_A_NEW_DATABASE.map(name => ({ type: 'table', name })))
        for (const key of settingKeys(db)) expect(SETTINGS_KEPT_IN_A_NEW_DATABASE.has(key), key).toBe(true)
      })
    } finally {
      rmSync(restoredDir, { recursive: true, force: true })
    }
  })

  it('starts a new group from the restored file that keeps every acknowledged write across a failover', async () => {
    const env = environment()
    const restoredDir = mkdtempSync(join(tmpdir(), 'sirannon-restored-'))
    try {
      const { restoredPath, restoredItems } = await restoreFromReplicatedGroup(env, restoredDir)
      expect(restoredItems).toHaveLength(4)

      await beginScenario(env)
      copyFileSync(restoredPath, dbPathFor(env, NODE_A))
      await startCluster(env)
      const acknowledged: ItemRow[] = [...restoredItems]
      await waitForItemsOnDisk(env, NODE_IDS, acknowledged, 30_000)

      for (let id = 101; id <= 103; id++) {
        const row = itemRow(id, NODE_A, `written-in-the-new-group-${id}`)
        await writeItemMajority(requireNode(env, NODE_A), row)
        acknowledged.push(row)
      }

      await killNode(env, NODE_A)
      const promotion = await waitForPrimary(env, [NODE_B, NODE_C], 30_000)
      expect(promotion.primaryTerm).toBe(2n)
      const promoted = promotion.currentPrimary.nodeId
      for (let id = 104; id <= 106; id++) {
        const row = itemRow(id, promoted, `written-after-the-failover-${id}`)
        await writeItemMajority(requireNode(env, promoted), row)
        acknowledged.push(row)
      }

      await restartNode(env, NODE_A)
      await waitForItemsOnDisk(env, NODE_IDS, acknowledged, 30_000)
      const converged = await waitForIdenticalFiles(env, NODE_IDS, 30_000)
      expect(converged).toEqual([...acknowledged].sort((left, right) => left.id - right.id))
    } finally {
      rmSync(restoredDir, { recursive: true, force: true })
    }
  })
})
