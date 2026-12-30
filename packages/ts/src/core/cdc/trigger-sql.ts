import type { SQLiteConnection } from '../driver/types.js'
import { CDC_TRIGGER_PREFIX, CHANGES_TABLE, REPLACED_ROWS_TABLE } from '../internal-tables.js'
import { isKeyword } from '../live/sql-tokens.js'
import { escId } from '../sql-identifiers.js'
import {
  selectTableExists,
  selectTriggerSql,
  selectUserTriggers,
  selectUserViewsAndTriggers,
} from '../system-catalog/index.js'
import { updateMissedCaptureSql } from '../system-catalog/missed-capture-table.js'
import type { CaptureShape } from './capture-shape.js'
import {
  type ConflictSql,
  conflictSql,
  keyChangedCondition,
  keyUpdateColumnList,
  pkRef,
  rowKey,
} from './conflict-sql.js'
import { SAFE_INT_BOUND_TEXT } from './encoding.js'
import { triggerLayout } from './trigger-guard.js'

const FULL_PRECISION_REAL_FORMAT = '%!.17g'
const POSITIVE_INFINITY_LITERAL = '9e999'
const TRIGGER_SUFFIXES = ['insert', 'update', 'delete', 'insert_conflicts', 'update_conflicts'] as const
const STAMP_COLUMNS = ', node_id, tx_id, hlc'
const STAMP_VALUES = ", '', '', ''"
const STAGED = `"${REPLACED_ROWS_TABLE}"`
const AFTER_TEXT_CASE = 'ELSE NULL END'
/** The end of an insert trigger that records TEXT as a JSON string, where the triggers of 0.5.8 end with a column. @internal */
export const TEXT_AS_STRING_INSERT_END = `${AFTER_TEXT_CASE})${STAMP_VALUES});\nEND`

interface CdcTriggerDefinition {
  name: string
  body: string
}

interface TriggerContext {
  changesTable: string
  table: string
  shape: CaptureShape
  conflicts: ConflictSql
}

/**
 * Drops a table's change-capture triggers, skipping each one that does not exist.
 *
 * @param conn - The writer connection on which to drop the triggers.
 * @param table - The table whose triggers to drop.
 */
export async function dropCdcTriggers(conn: SQLiteConnection, table: string): Promise<void> {
  for (const suffix of TRIGGER_SUFFIXES) {
    await conn.exec(`DROP TRIGGER IF EXISTS "${CDC_TRIGGER_PREFIX}${table}_${suffix}"`)
  }
}

/**
 * Creates the triggers that record each write to a table in the change log, including each row that a `REPLACE` conflict resolution deletes, and leaves in place each trigger that already exists under the same name.
 *
 * @param conn - The writer connection on which to create the triggers.
 * @param changesTable - The change log that the triggers write to.
 * @param table - The watched table.
 * @param shape - The columns, row identity, and unique keys of the table.
 */
export async function installCdcTriggers(
  conn: SQLiteConnection,
  changesTable: string,
  table: string,
  shape: CaptureShape,
): Promise<void> {
  for (const trigger of cdcTriggerDefinitions(changesTable, table, shape)) {
    await conn.exec(`CREATE TRIGGER IF NOT EXISTS ${trigger.body}`)
  }
}

/**
 * Returns whether the database holds every change-capture trigger for a table exactly as {@link installCdcTriggers} would create it now, so that triggers left by an earlier session with other columns or older SQL can be replaced.
 *
 * @param conn - The connection to read the schema through.
 * @param changesTable - The change log that the triggers write to.
 * @param table - The watched table.
 * @param shape - The columns, row identity, and unique keys of the table.
 * @returns `true` when every trigger exists with the expected statement.
 */
export async function cdcTriggersMatch(
  conn: SQLiteConnection,
  changesTable: string,
  table: string,
  shape: CaptureShape,
): Promise<boolean> {
  for (const trigger of cdcTriggerDefinitions(changesTable, table, shape)) {
    const stored = await selectTriggerSql(conn, trigger.name)
    if (stored === null || stored.trim() !== `CREATE TRIGGER ${trigger.body}`) {
      return false
    }
  }
  return true
}

function cdcTriggerDefinitions(changesTable: string, table: string, shape: CaptureShape): CdcTriggerDefinition[] {
  const context: TriggerContext = { changesTable, table, shape, conflicts: conflictSql(table, shape) }
  const name = (suffix: (typeof TRIGGER_SUFFIXES)[number]) => `${CDC_TRIGGER_PREFIX}${table}_${suffix}`
  const changes = `INSERT INTO "${changesTable}"`
  const newJson = buildJsonObject(shape.columns, 'NEW')
  const oldJson = buildJsonObject(shape.columns, 'OLD')
  const newPk = changeKey(shape, 'NEW')
  const oldPk = changeKey(shape, 'OLD')
  const source = `"${table}"`
  const otherThanOld = ` AND ${rowKey(shape, source)} IS NOT ${rowKey(shape, 'OLD')}`
  const keyChanged = `(${keyChangedCondition(table, shape)})`

  return [
    {
      name: name('insert_conflicts'),
      body: triggerBody(
        name('insert_conflicts'),
        `BEFORE INSERT ON ${source}\nWHEN ${anyConflict(context, '')}`,
        stageReplacedRows(context, ''),
      ),
    },
    {
      name: name('update_conflicts'),
      body: triggerBody(
        name('update_conflicts'),
        `BEFORE UPDATE OF ${keyUpdateColumnList(table, shape)} ON ${source}\nWHEN ${keyChanged} AND (${anyConflict(context, otherThanOld)})`,
        stageReplacedRows(context, otherThanOld),
      ),
    },
    {
      name: name('insert'),
      body: triggerBody(name('insert'), `AFTER INSERT ON ${source}`, [
        ...logReplacedRows(context, ''),
        `${changes} (table_name, operation, row_id, new_data${STAMP_COLUMNS})
VALUES ('${table}', 'INSERT', ${newPk}, ${newJson}${STAMP_VALUES});`,
      ]),
    },
    {
      name: name('update'),
      body: triggerBody(name('update'), `AFTER UPDATE ON ${source}`, [
        `DELETE FROM ${STAGED} WHERE table_name = '${table}' AND row_key = ${rowKey(shape, 'OLD')};`,
        ...logReplacedRows(context, `${keyChanged} AND `),
        ...updateEvents(changes, table, shape, { newJson, oldJson, newPk }),
      ]),
    },
    {
      name: name('delete'),
      body: triggerBody(name('delete'), `AFTER DELETE ON ${source}`, [
        `${changes} (table_name, operation, row_id, old_data${STAMP_COLUMNS})
VALUES ('${table}', 'DELETE', ${oldPk}, ${oldJson}${STAMP_VALUES});`,
        `DELETE FROM ${STAGED} WHERE table_name = '${table}' AND row_key = ${rowKey(shape, 'OLD')};`,
      ]),
    },
  ]
}

function changeKey(shape: CaptureShape, ref: string): string {
  return shape.pkColumns.length ? pkRef(shape.pkColumns, ref) : rowKey(shape, ref)
}

function triggerBody(name: string, timing: string, statements: readonly string[]): string {
  return `"${name}"\n${timing}\nBEGIN\n${statements.join('\n')}\nEND`
}

function anyConflict(context: TriggerContext, extra: string): string {
  return context.conflicts.matches
    .map(match => `EXISTS (SELECT 1 FROM "${context.table}" WHERE ${match}${extra})`)
    .join(' OR ')
}

function stageReplacedRows(context: TriggerContext, extra: string): string[] {
  const { table, shape } = context
  const source = `"${table}"`
  const token = context.conflicts.token ?? "''"
  return context.conflicts.matches.map(
    match => `INSERT OR REPLACE INTO ${STAGED} (table_name, row_key, match_key, row_id, old_data)
SELECT '${table}', ${rowKey(shape, source)}, ${token}, ${changeKey(shape, source)}, ${buildJsonObject(shape.columns, source)}
FROM ${source} WHERE ${match}${extra};`,
  )
}

function logReplacedRows(context: TriggerContext, guard: string): string[] {
  const { changesTable, table, shape } = context
  const source = `"${table}"`
  const newKey = rowKey(shape, 'NEW')
  const token = context.conflicts.token
  const ofWrite = (ref: string) =>
    token === null
      ? `${ref}.table_name = '${table}' AND ${ref}.match_key = '' AND ${ref}.row_key = ${newKey}`
      : `${ref}.table_name = '${table}' AND ${ref}.match_key = ${token}`
  const removed =
    token === null
      ? ''
      : `\nAND (staged.row_key = ${newKey} OR NOT EXISTS (SELECT 1 FROM ${source} WHERE ${rowKey(shape, source)} = staged.row_key))`
  return [
    `INSERT INTO "${changesTable}" (table_name, operation, row_id, old_data${STAMP_COLUMNS})
SELECT '${table}', 'DELETE', staged.row_id, staged.old_data${STAMP_VALUES}
FROM ${STAGED} AS staged
WHERE ${guard}${ofWrite('staged')}${removed};`,
    `DELETE FROM ${STAGED} WHERE ${guard}${ofWrite(STAGED)};`,
  ]
}

function updateEvents(
  changes: string,
  table: string,
  shape: CaptureShape,
  images: { newJson: string; oldJson: string; newPk: string },
): string[] {
  const { newJson, oldJson, newPk } = images
  if (shape.pkColumns.length > 0) {
    return [
      `${changes} (table_name, operation, row_id, old_data, new_data${STAMP_COLUMNS})
VALUES ('${table}', 'UPDATE', ${newPk}, ${oldJson}, ${newJson}${STAMP_VALUES});`,
    ]
  }
  return [
    `${changes} (table_name, operation, row_id, old_data, new_data${STAMP_COLUMNS})
SELECT '${table}', 'UPDATE', ${newPk}, ${oldJson}, ${newJson}${STAMP_VALUES} WHERE ${rowKey(shape, 'OLD')} = ${newPk};`,
    `${changes} (table_name, operation, row_id, old_data${STAMP_COLUMNS})
SELECT '${table}', 'DELETE', ${rowKey(shape, 'OLD')}, ${oldJson}${STAMP_VALUES} WHERE ${rowKey(shape, 'OLD')} <> ${newPk};`,
    `${changes} (table_name, operation, row_id, new_data${STAMP_COLUMNS})
SELECT '${table}', 'INSERT', ${newPk}, ${newJson}${STAMP_VALUES} WHERE ${rowKey(shape, 'OLD')} <> ${newPk};`,
  ]
}

function buildJsonObject(columns: string[], ref: string): string {
  const pairs = columns
    .map(col => {
      const ident = `${ref}."${escId(col)}"`
      return (
        `'${escStr(col)}', ` +
        `CASE typeof(${ident}) ` +
        `WHEN 'integer' THEN iif(${ident} BETWEEN -${SAFE_INT_BOUND_TEXT} AND ${SAFE_INT_BOUND_TEXT}, ${ident}, ` +
        `json_object('__sirannon_int', printf('%d', ${ident}))) ` +
        `WHEN 'real' THEN json(iif(abs(${ident}) = ${POSITIVE_INFINITY_LITERAL}, ` +
        `iif(${ident} > 0, '${POSITIVE_INFINITY_LITERAL}', '-${POSITIVE_INFINITY_LITERAL}'), ` +
        `printf('${FULL_PRECISION_REAL_FORMAT}', ${ident}))) ` +
        `WHEN 'blob' THEN json_object('__sirannon_blob', hex(${ident})) ` +
        `WHEN 'text' THEN ${ident} || '' ${AFTER_TEXT_CASE}`
      )
    })
    .join(', ')
  return `json_object(${pairs})`
}

function escStr(name: string): string {
  return name.replace(/'/g, "''")
}

/**
 * The names of the three temporary triggers through which a key change records the key of each row that a write to
 * one table touches.
 *
 * @internal
 */
export interface KeyChangeCaptureTriggerNames {
  readonly insert: string
  readonly update: string
  readonly delete: string
}

/**
 * Creates the temporary triggers that write the key of each row that an insert, an update, or a delete on a table
 * touches into a key change's log, where an update logs the key from before and the key from after.
 *
 * @param conn - The original's writer.
 * @param triggers - The trigger names.
 * @param table - The captured table in the main schema.
 * @param log - The temporary log table, which the triggers address without a schema, as SQLite requires inside a
 * trigger body.
 * @param keys - The quoted columns that make up each row's key.
 * @returns A promise that settles once every trigger exists.
 * @internal
 */
export async function installKeyChangeCaptureTriggers(
  conn: SQLiteConnection,
  triggers: KeyChangeCaptureTriggerNames,
  table: string,
  log: string,
  keys: readonly string[],
): Promise<void> {
  const logOf = (row: 'NEW' | 'OLD') =>
    `INSERT INTO "${escId(log)}" VALUES (${keys.map(key => `${row}.${key}`).join(', ')});`
  const on = `main."${escId(table)}"`
  await conn.exec(`CREATE TEMP TRIGGER "${escId(triggers.insert)}" AFTER INSERT ON ${on} BEGIN ${logOf('NEW')} END`)
  await conn.exec(
    `CREATE TEMP TRIGGER "${escId(triggers.update)}" AFTER UPDATE ON ${on} BEGIN ${logOf('OLD')} ${logOf('NEW')} END`,
  )
  await conn.exec(`CREATE TEMP TRIGGER "${escId(triggers.delete)}" AFTER DELETE ON ${on} BEGIN ${logOf('OLD')} END`)
}

/**
 * Drops a key change's temporary capture triggers on one table, skipping each one that does not exist.
 *
 * @param conn - The original's writer.
 * @param triggers - The trigger names.
 * @returns A promise that settles once every trigger is gone.
 * @internal
 */
export async function dropKeyChangeCaptureTriggers(
  conn: SQLiteConnection,
  triggers: KeyChangeCaptureTriggerNames,
): Promise<void> {
  for (const name of [triggers.insert, triggers.update, triggers.delete]) {
    await conn.exec(`DROP TRIGGER IF EXISTS temp."${escId(name)}"`)
  }
}

/**
 * Drops every trigger of the main schema, so that no trigger runs while a key change applies writes to the new file.
 *
 * @param conn - The connection to the new file.
 * @returns The statements that create the triggers again.
 * @internal
 */
export async function dropMainSchemaTriggers(conn: SQLiteConnection): Promise<string[]> {
  const triggers = (await (
    await conn.prepare("SELECT name, sql FROM main.sqlite_schema WHERE type = 'trigger' AND sql IS NOT NULL")
  ).all()) as { name: string; sql: string }[]
  for (const trigger of triggers) await conn.exec(`DROP TRIGGER main."${escId(trigger.name)}"`)
  return triggers.map(trigger => trigger.sql)
}

/**
 * Drops every view and trigger of the main schema that the application created, so that a full copy loads its rows
 * with no trigger of the database in place and then creates the source's views and triggers.
 *
 * @param conn - The joining node's writer connection.
 * @returns A promise that settles once every such view and trigger is gone.
 * @internal
 */
export async function dropUserViewsAndTriggers(conn: SQLiteConnection): Promise<void> {
  for (const routine of await selectUserViewsAndTriggers(conn)) {
    const kind = routine.type === 'view' ? 'VIEW' : 'TRIGGER'
    await conn.exec(`DROP ${kind} IF EXISTS main."${escId(routine.name)}"`)
  }
}

/**
 * Creates the triggers of the main schema again, once a key change has applied its last write to the new file.
 *
 * @param conn - The connection to the new file.
 * @param statements - The statements that {@link dropMainSchemaTriggers} returned.
 * @returns A promise that settles once every trigger exists.
 * @internal
 */
export async function createMainSchemaTriggers(conn: SQLiteConnection, statements: readonly string[]): Promise<void> {
  for (const statement of statements) await conn.exec(statement)
}

/**
 * Counts writes to watched tables and their capture tables on this connection. The counter also records entrance
 * into an existing user trigger so that SQLite's statement rollback can discard that record with the trigger work.
 *
 * @param tx - The writer inside the replicated transaction.
 * @param tables - The tables that already capture their changes.
 * @internal
 */
export async function refreshMissedCaptureTriggers(tx: SQLiteConnection, tables: readonly string[]): Promise<void> {
  const prefix = CDC_TRIGGER_PREFIX + 'concern_'
  let index = 0
  const install = async (table: string, event: string, recognised: boolean) => {
    await tx.exec(
      `CREATE TEMP TRIGGER "${prefix}${index++}" ${event} ON main."${escId(table)}" BEGIN ${updateMissedCaptureSql(recognised)} END`,
    )
  }
  const tracked = [...tables, CHANGES_TABLE]
  if (await selectTableExists(tx, REPLACED_ROWS_TABLE)) tracked.push(REPLACED_ROWS_TABLE)
  for (const table of tracked) {
    for (const op of ['INSERT', 'UPDATE', 'DELETE']) await install(table, 'AFTER ' + op, true)
  }
  for (const trigger of await selectUserTriggers(tx)) {
    const layout = triggerLayout(trigger.sql)
    if (!layout) continue
    const header = layout.tokens.slice(0, layout.on)
    const event = header.findIndex(
      (token, i) =>
        i > 2 && ['before', 'after', 'instead', 'insert', 'update', 'delete'].some(word => isKeyword(token, word)),
    )
    if (event < 0) continue
    await install(trigger.tbl_name, trigger.sql.slice(header[event].start, layout.tokens[layout.on].start), false)
  }
}

/**
 * Removes the counter triggers before the writer releases the transaction.
 *
 * @param tx - The writer that installed the triggers.
 * @internal
 */
export async function dropCaptureCountTriggers(tx: SQLiteConnection): Promise<void> {
  const installed = await (
    await tx.prepare("SELECT name FROM temp.sqlite_schema WHERE type = 'trigger' AND name GLOB ?")
  ).all<{ name: string }>(CDC_TRIGGER_PREFIX + 'concern_*')
  for (const { name } of installed) await tx.exec(`DROP TRIGGER temp."${escId(name)}"`)
}
