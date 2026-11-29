import type { SQLiteConnection } from '../driver/types.js'
import { CDC_TRIGGER_PREFIX } from '../internal-tables.js'
import { escId } from '../sql-identifiers.js'
import { ReplicationError } from '../sync/errors.js'
import {
  ensureTriggerSilenceTable,
  type SchemaRoutineRow,
  selectCapturedTableNames,
  selectUserTriggers,
} from '../system-catalog/index.js'
import {
  guardedTriggerSql,
  type TriggerGuardDecision,
  triggerGuardDecision,
  triggerLayout,
  triggerWriteTargets,
  unguardedTriggerSql,
} from './trigger-guard.js'

interface PlannedTrigger {
  row: SchemaRoutineRow
  writes: string[]
  desired: string
}

/**
 * Returns the names of the tables whose writes reach the change log, in lower case, which are the tables that carry
 * Sirannon's change-capture triggers.
 *
 * @param conn - The connection to read the schema through.
 * @param changesTable - The change log that the capture triggers write to.
 * @returns The watched table names.
 * @internal
 */
export async function selectWatchedTableSet(conn: SQLiteConnection, changesTable: string): Promise<Set<string>> {
  const tables = await selectCapturedTableNames(conn, CDC_TRIGGER_PREFIX, changesTable)
  return new Set(tables.map(table => table.toLowerCase()))
}

/**
 * Returns the message that explains why a trigger which writes to watched and unwatched tables cannot replicate.
 *
 * @param trigger - The trigger's name.
 * @param decision - The decision that found the trigger mixed.
 * @returns The message, which names the trigger and both sets of tables.
 * @internal
 */
export function mixedTriggerMessage(trigger: string, decision: TriggerGuardDecision): string {
  if (decision.kind !== 'mixed') return `Trigger '${trigger}' writes only one kind of table`
  return `Trigger '${trigger}' writes to the watched tables ${decision.watched.join(', ')} and to the unwatched tables ${decision.unwatched.join(', ')}. Rows in watched tables reach every node as changes, while rows in unwatched tables come only from the trigger, so no node can apply this trigger's writes correctly. Watch every table that it writes to, unwatch them all, or split it into two triggers.`
}

/**
 * Returns the message that explains why a trigger whose body Sirannon cannot read blocks replication and change
 * capture changes.
 *
 * @param trigger - The trigger's name.
 * @returns The message, which names the trigger.
 * @internal
 */
export function unreadableTriggerMessage(trigger: string): string {
  return `Trigger '${trigger}' holds a body that Sirannon cannot read, so Sirannon cannot tell which tables it writes to or whether a node that applies changes may run it. Recreate it with a body of INSERT, REPLACE, UPDATE, DELETE, and SELECT statements, or drop it.`
}

/**
 * Returns the statement that a node executes for a new trigger: guarded when every table that the trigger writes to is
 * watched or the trigger writes to none, and as written when every one is unwatched.
 *
 * @param sql - The `CREATE TRIGGER` statement, without the guard.
 * @param name - The trigger's name.
 * @param writes - The tables that the trigger's body writes to.
 * @param watched - The watched table names, in lower case.
 * @returns The statement to execute and replicate.
 * @throws {@link ReplicationError} when the trigger writes to watched and unwatched tables.
 * @internal
 */
export function decidedTriggerSql(
  sql: string,
  name: string,
  writes: readonly string[],
  watched: ReadonlySet<string>,
): string {
  const decision = triggerGuardDecision(writes, watched)
  if (decision.kind === 'mixed') throw new ReplicationError(mixedTriggerMessage(name, decision))
  return decision.kind === 'guarded' ? guardedTriggerSql(sql) : sql
}

/**
 * Brings the guard of every trigger in line with which tables are watched now, and returns the statements that it
 * executed, so that a primary can replicate them in the same transaction.
 *
 * A trigger whose guard has to change is created again, together with every other trigger on its table, in the order in
 * which SQLite stores them, so that the triggers on each table keep the order in which they fire.
 *
 * @param conn - The writer connection, inside the caller's transaction.
 * @param changesTable - The change log that the capture triggers write to.
 * @returns The `DROP TRIGGER IF EXISTS` and `CREATE TRIGGER` statements, in the order in which they ran, or an empty
 * list when every guard was in line.
 * @throws {@link ReplicationError} naming the first trigger that writes to watched and unwatched tables, or whose body
 * Sirannon cannot read.
 * @internal
 */
export async function reconcileTriggerGuards(conn: SQLiteConnection, changesTable: string): Promise<string[]> {
  const triggers = await selectUserTriggers(conn)
  if (triggers.length === 0) return []
  const watched = await selectWatchedTableSet(conn, changesTable)
  const planned = triggers.map(row => planTrigger(row, watched))
  const rebuiltTables = new Set(
    planned.filter(trigger => trigger.desired !== trigger.row.sql).map(trigger => trigger.row.tbl_name.toLowerCase()),
  )
  if (rebuiltTables.size === 0) return []

  await ensureTriggerSilenceTable(conn)
  const rebuilt = planned.filter(trigger => rebuiltTables.has(trigger.row.tbl_name.toLowerCase()))
  const statements: string[] = []
  for (const trigger of rebuilt) {
    const drop = `DROP TRIGGER IF EXISTS "${escId(trigger.row.name)}"`
    await conn.exec(drop)
    statements.push(drop)
  }
  for (const trigger of rebuilt) {
    await conn.exec(trigger.desired)
    statements.push(trigger.desired)
  }
  return statements
}

function planTrigger(row: SchemaRoutineRow, watched: ReadonlySet<string>): PlannedTrigger {
  const { sql: userSql, guarded } = unguardedTriggerSql(row.sql)
  const layout = triggerLayout(userSql)
  const writes = layout === null ? null : triggerWriteTargets(layout)
  if (writes === null) throw new ReplicationError(unreadableTriggerMessage(row.name))
  const decision = triggerGuardDecision(writes, watched)
  if (decision.kind === 'mixed') throw new ReplicationError(mixedTriggerMessage(row.name, decision))
  if (decision.kind === 'guarded') return { row, writes, desired: guarded ? row.sql : guardedTriggerSql(userSql) }
  return { row, writes, desired: guarded ? userSql : row.sql }
}

/**
 * Returns the first trigger that a watch or an unwatch of one table would leave writing to watched and unwatched
 * tables, or whose body Sirannon cannot read, with the message that explains it.
 *
 * @param conn - The connection to read the schema through.
 * @param changesTable - The change log that the capture triggers write to.
 * @param table - The table that the caller wants to watch or unwatch.
 * @param watching - `true` for a watch, `false` for an unwatch.
 * @returns The message, or `null` when every trigger that writes to the table keeps one kind of table.
 * @internal
 */
export async function triggerMixedByWatchChange(
  conn: SQLiteConnection,
  changesTable: string,
  table: string,
  watching: boolean,
): Promise<string | null> {
  const triggers = await selectUserTriggers(conn)
  if (triggers.length === 0) return null
  const watched = await selectWatchedTableSet(conn, changesTable)
  const folded = table.toLowerCase()
  const after = new Set(watched)
  if (watching) after.add(folded)
  else after.delete(folded)
  for (const row of triggers) {
    const layout = triggerLayout(unguardedTriggerSql(row.sql).sql)
    const writes = layout === null ? null : triggerWriteTargets(layout)
    if (writes === null) return unreadableTriggerMessage(row.name)
    if (!writes.some(write => write.toLowerCase() === folded)) continue
    const decision = triggerGuardDecision(writes, after)
    if (decision.kind === 'mixed' && triggerGuardDecision(writes, watched).kind !== 'mixed') {
      return mixedTriggerMessage(row.name, decision)
    }
  }
  return null
}
