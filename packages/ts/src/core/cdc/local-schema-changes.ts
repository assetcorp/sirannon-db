import type { SQLiteConnection } from '../driver/types.js'
import { followExpiryRules } from '../row-expiry/expiry-rules.js'
import { runSchemaChange, type SchemaChangeEffects, undoSchemaChangeEffects } from '../sync/schema-change-run.js'
import type { ChangeTracker } from './change-tracker.js'
import { isCdcRelevantDdl } from './ddl-handler.js'
import { tableChangeOf } from './schema-statement.js'

const SCHEMA_CHANGE_SAVEPOINT = 'sirannon_schema_change'

/**
 * Executes the schema changes that a caller makes on a database without a replication engine, and changes the
 * change-capture triggers, the column versions, and the expiry rules in the same transaction.
 *
 * @internal
 */
export class LocalSchemaChanges {
  private readonly undo: (() => void)[] = []

  constructor(private readonly tracker: () => ChangeTracker | null) {}

  /**
   * Returns what `write` returns. When `write` throws, this method restores the set of watched tables from before the
   * schema changes of `write`.
   *
   * @param joined - Whether an enclosing transaction is open, which can roll back after `write` returns.
   * @param write - Executes the write and commits it.
   * @returns What `write` returns.
   */
  async within<T>(joined: boolean, write: () => Promise<T>): Promise<T> {
    if (!joined) this.undo.length = 0
    const mark = this.undo.length
    try {
      const value = await write()
      if (!joined) this.undo.length = 0
      return value
    } catch (error) {
      for (const restore of this.undo.splice(mark).reverse()) restore()
      throw error
    }
  }

  /**
   * Adds a function that {@link LocalSchemaChanges.within} calls when its write throws.
   *
   * @param restore - Restores the set of watched tables.
   */
  onRollback(restore: () => void): void {
    this.undo.push(restore)
  }

  /**
   * Returns what `execute` returns for one statement. For a change to a table or an index, the triggers of every
   * watched table match the new schema before the savepoint ends.
   *
   * @param conn - The writer connection, inside or outside a transaction.
   * @param sql - The statement.
   * @param execute - Executes the statement on `conn`.
   * @returns What `execute` returns.
   */
  async run<T>(conn: SQLiteConnection, sql: string, execute: () => Promise<T>): Promise<T> {
    const tracker = isCdcRelevantDdl(sql) ? this.tracker() : null
    const change = tracker === null ? null : tableChangeOf(sql)
    if (change === null) return followExpiryRules(conn, sql, execute)
    const effects: SchemaChangeEffects = { undo: [], droppedTables: [] }
    await conn.exec(`SAVEPOINT ${SCHEMA_CHANGE_SAVEPOINT}`)
    try {
      const planned = { statement: sql, change }
      const result = await runSchemaChange(conn, planned, tracker, effects, execute, { keepsDroppedVersions: true })
      await conn.exec(`RELEASE ${SCHEMA_CHANGE_SAVEPOINT}`)
      this.undo.push(...effects.undo)
      return result
    } catch (error) {
      undoSchemaChangeEffects(effects)
      try {
        await conn.exec(`ROLLBACK TO ${SCHEMA_CHANGE_SAVEPOINT}`)
        await conn.exec(`RELEASE ${SCHEMA_CHANGE_SAVEPOINT}`)
      } catch {}
      throw error
    }
  }
}
