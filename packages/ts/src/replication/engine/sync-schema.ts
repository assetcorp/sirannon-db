import { dropUserViewsAndTriggers } from '../../core/cdc/trigger-sql.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { checkReceivedSchemaChange, type PlannedSchemaChange } from '../../core/sync/schema-change-run.js'
import { ensureTriggerSilenceTable, setForeignKeysEnabled } from '../../core/system-catalog/index.js'
import { SyncError } from '../errors.js'
import type { ReplicationEngine } from './engine.js'
import { groupReplaysSchemaObjects } from './schema-statement.js'

const SCHEMA_BATCH_KINDS: ReadonlySet<PlannedSchemaChange['change']['kind']> = new Set([
  'create-table',
  'create-index',
  'create-view',
  'create-trigger',
])

function plannedSchemaStatement(ddl: string): PlannedSchemaChange {
  const planned = checkReceivedSchemaChange(ddl)
  if (typeof planned === 'string') throw new SyncError(`Unsafe DDL in schema batch: ${ddl}, because ${planned}`)
  if (!SCHEMA_BATCH_KINDS.has(planned.change.kind)) {
    throw new SyncError(`Unsafe DDL in schema batch: ${ddl}, because a schema batch creates objects only`)
  }
  return planned
}

function ifNotExists(statement: string): string {
  return statement
    .replace(/^\s*CREATE\s+TABLE\b(?!\s+IF\s+NOT\s+EXISTS)/i, 'CREATE TABLE IF NOT EXISTS')
    .replace(/^\s*CREATE\s+(UNIQUE\s+)?INDEX\b(?!\s+IF\s+NOT\s+EXISTS)/i, 'CREATE $1INDEX IF NOT EXISTS')
    .replace(/^\s*CREATE\s+VIEW\b(?!\s+IF\s+NOT\s+EXISTS)/i, 'CREATE VIEW IF NOT EXISTS')
    .replace(/^\s*CREATE\s+TRIGGER\b(?!\s+IF\s+NOT\s+EXISTS)/i, 'CREATE TRIGGER IF NOT EXISTS')
}

/**
 * Applies the schema batch of a full copy to the joining node and returns the triggers that it holds back until the
 * copy's rows are in place, so that no trigger of the database runs while the copy loads.
 *
 * In a group whose members replay views and triggers, the node first drops every view and trigger that it holds, so
 * that it ends with the source's set. It then creates the source's tables, indexes, and views.
 *
 * @param engine - The joining node's engine.
 * @param schema - The statements of the schema batch, in the order that the source sent them.
 * @returns The `CREATE TRIGGER` statements to execute once the copy is verified, in the source's order.
 * @throws {@link SyncError} when a statement is not a table, index, view, or trigger that replicas can replay.
 * @internal
 */
export async function applySyncSchema(engine: ReplicationEngine, schema: readonly string[]): Promise<string[]> {
  const planned = schema.map(plannedSchemaStatement)
  const conn = engine.writerConn
  await setForeignKeysEnabled(conn, false)
  if (groupReplaysSchemaObjects(engine)) await dropUserViewsAndTriggers(conn)
  for (const { statement, change } of planned) {
    if (change.kind !== 'create-trigger') await conn.exec(ifNotExists(statement))
  }
  return planned.filter(({ change }) => change.kind === 'create-trigger').map(({ statement }) => statement)
}

/**
 * Creates the triggers that {@link applySyncSchema} held back, once the copy's rows and change capture are in place.
 *
 * @param conn - The joining node's writer connection.
 * @param triggers - The held `CREATE TRIGGER` statements.
 * @returns A promise that settles once every trigger exists.
 * @internal
 */
export async function createSyncedTriggers(conn: SQLiteConnection, triggers: readonly string[]): Promise<void> {
  if (triggers.length === 0) return
  await ensureTriggerSilenceTable(conn)
  for (const statement of triggers) await conn.exec(ifNotExists(statement))
}
