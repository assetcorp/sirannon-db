import type { ChangeTracker } from '../cdc/change-tracker.js'
import { executeAllowingColumnDrop } from '../cdc/column-drop.js'
import { guardedTriggerSql, unguardedTriggerSql } from '../cdc/trigger-guard.js'
import type { SQLiteConnection } from '../driver/types.js'
import { CDC_TRIGGER_PREFIX, COLUMN_VERSIONS_TABLE } from '../internal-tables.js'
import { followExpiryRules } from '../row-expiry/expiry-rules.js'
import {
  deleteColumnVersionsOfColumn,
  deleteColumnVersionsOfTable,
  ensureReplacedRowsTable,
  selectCapturedTableNames,
  selectOrdinaryTableName,
  selectTableExists,
  updateColumnVersionsColumnName,
  updateColumnVersionsTableName,
} from '../system-catalog/index.js'
import { BatchValidationError } from './errors.js'
import { checkSchemaChange, type SchemaChange } from './schema-change.js'

const CREATE_TRIGGER_START_RE = /^CREATE\s+TRIGGER\b/i
const STATEMENT_PREVIEW_LENGTH = 120
const CAPTURE_SHAPE_KINDS: ReadonlySet<SchemaChange['kind']> = new Set([
  'add-column',
  'rename-table',
  'rename-column',
  'drop-column',
  'create-index',
  'drop-index',
])

/**
 * Holds one schema change ready to execute: the statement and what it changes.
 *
 * @internal
 */
export interface PlannedSchemaChange {
  readonly statement: string
  readonly change: SchemaChange
}

/**
 * Collects what one transaction's schema changes leave for its caller: the calls that restore the change tracker's
 * records when the transaction rolls back, and the tables that it dropped without a change tracker, which the caller
 * stops watching once the transaction commits.
 *
 * @internal
 */
export interface SchemaChangeEffects {
  readonly undo: (() => void)[]
  readonly droppedTables: string[]
}

/**
 * Says how one node treats the tables that a schema change creates or drops.
 *
 * @internal
 */
export interface SchemaChangeOptions {
  /** Whether the node watches a table in the transaction that creates it. */
  readonly watchCreated?: boolean
  /**
   * Whether the column versions of a dropped table stay for the next table of the same name, so that a rebuild of the
   * table in several statements keeps them.
   */
  readonly keepsDroppedVersions?: boolean
}

/**
 * Returns the schema change that a peer sent, checked against the replication allowlist, with the statement that this
 * node executes for it. A trigger keeps the guard that the sender gave it, and only that exact guard, so that every
 * node stores the same statement.
 *
 * @param sql - The statement from the batch or the first-sync schema.
 * @returns The statement and the change.
 * @throws {@link BatchValidationError} when replicas cannot replay the statement.
 * @internal
 */
export function receivedSchemaChange(sql: string): PlannedSchemaChange {
  const checked = checkReceivedSchemaChange(sql)
  if (typeof checked === 'string') {
    throw new BatchValidationError(
      `Unsafe or missing DDL statement: ${sql.slice(0, STATEMENT_PREVIEW_LENGTH)}, because ${checked}`,
    )
  }
  return checked
}

/**
 * Returns the schema change that a peer sent, as {@link receivedSchemaChange} does, or the reason that replicas cannot
 * replay it.
 *
 * @param sql - The statement from the batch or the first-sync schema.
 * @returns The statement and the change, or the refusal.
 * @internal
 */
export function checkReceivedSchemaChange(sql: string): PlannedSchemaChange | string {
  const { sql: userSql, guarded } = CREATE_TRIGGER_START_RE.test(sql)
    ? unguardedTriggerSql(sql)
    : { sql, guarded: false }
  const check = checkSchemaChange(userSql)
  if ('refusal' in check) return check.refusal
  const statement = check.change.kind === 'create-trigger' && guarded ? guardedTriggerSql(userSql) : userSql
  return { statement, change: check.change }
}

/**
 * Executes one schema change and keeps change capture and the per-column versions in step with it, inside the
 * caller's transaction: a dropped column of a watched table leaves its capture triggers out of SQLite's way, a renamed
 * watched table keeps its capture under the new name, a dropped watched table leaves the watched set, and the versions
 * of a renamed or dropped column or table move or go with it.
 *
 * @param conn - The writer connection, inside the transaction.
 * @param planned - The statement and the change.
 * @param tracker - The change tracker of the database, or `null` when it watches nothing.
 * @param effects - Receives the undo calls and the dropped tables.
 * @param execute - Executes the statement on `conn`.
 * @param options - How this node treats a created and a dropped table.
 * @returns What `execute` returns.
 * @internal
 */
export async function runSchemaChange<T>(
  conn: SQLiteConnection,
  planned: PlannedSchemaChange,
  tracker: ChangeTracker | null,
  effects: SchemaChangeEffects,
  execute: (statement: string) => Promise<T>,
  { watchCreated = false, keepsDroppedVersions = false }: SchemaChangeOptions = {},
): Promise<T> {
  const { statement, change } = planned
  if (tracker !== null) effects.undo.push(tracker.restorePoint())
  if (tracker !== null && CAPTURE_SHAPE_KINDS.has(change.kind)) await adoptCapturedTables(conn, tracker)
  const renamedFrom = change.kind === 'rename-table' ? await selectOrdinaryTableName(conn, change.table) : null
  const droppedTable = change.kind === 'drop-table' ? await selectOrdinaryTableName(conn, change.table) : null
  const result =
    change.kind === 'drop-column'
      ? await executeAllowingColumnDrop(tracker, conn, statement, () => execute(statement))
      : await followExpiryRules(conn, statement, () => execute(statement))

  const versioned = await selectTableExists(conn, COLUMN_VERSIONS_TABLE)
  if (change.kind === 'create-table' && watchCreated && tracker) {
    effects.undo.push(await tracker.watchCreatedTable(conn, change.table))
  } else if (change.kind === 'rename-table') {
    const renamedTo = await selectOrdinaryTableName(conn, change.to)
    if (renamedFrom !== null && renamedTo !== null) {
      await tracker?.followRename(conn, renamedFrom, renamedTo)
      if (versioned) await updateColumnVersionsTableName(conn, renamedFrom, renamedTo)
    }
  } else if (change.kind === 'rename-column' && versioned) {
    const table = await selectOrdinaryTableName(conn, change.table)
    if (table !== null) await updateColumnVersionsColumnName(conn, table, change.column, change.to)
  } else if (change.kind === 'drop-column' && versioned) {
    const table = await selectOrdinaryTableName(conn, change.table)
    if (table !== null) await deleteColumnVersionsOfColumn(conn, table, change.column)
  } else if (change.kind === 'drop-table') {
    if (tracker === null) effects.droppedTables.push(change.table)
    else await tracker.forgetDroppedTable(conn, change.table)
    if (versioned && droppedTable !== null && !keepsDroppedVersions) {
      await deleteColumnVersionsOfTable(conn, droppedTable)
    }
  }
  await tracker?.refreshAllTriggersUsingConnection(conn)
  return result
}

async function adoptCapturedTables(conn: SQLiteConnection, tracker: ChangeTracker): Promise<void> {
  const captured = await selectCapturedTableNames(conn, CDC_TRIGGER_PREFIX, tracker.changeLogTable)
  const unwatched = captured.filter(table => tracker.watchedTableNamed(table) === undefined)
  if (unwatched.length > 0) await ensureReplacedRowsTable(conn)
  for (const table of unwatched) await tracker.adoptTable(conn, table)
}

/**
 * Runs every undo call that a rolled-back transaction's schema changes left, newest first.
 *
 * @param effects - The effects of the transaction.
 * @internal
 */
export function undoSchemaChangeEffects(effects: SchemaChangeEffects): void {
  for (const undo of effects.undo.splice(0).reverse()) undo()
}
