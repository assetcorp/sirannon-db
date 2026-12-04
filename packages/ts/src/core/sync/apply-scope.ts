import { reconcileTriggerGuards } from '../cdc/trigger-guards.js'
import type { SQLiteConnection } from '../driver/types.js'
import {
  deleteTriggerSilence,
  ensureTriggerSilenceTable,
  insertTriggerSilence,
  selectSchemaVersion,
} from '../system-catalog/index.js'

/**
 * Says who decides each trigger's guard on a node that applies changes: `'received'` keeps the guard that the sending
 * node gave each trigger, as a replica does, and `'local'` works it out from this node's watched tables, as a device
 * sync node does.
 *
 * @internal
 */
export type TriggerGuardSource = 'received' | 'local'

/**
 * Opens the transaction in which a node applies another node's changes: guarded triggers stay silent, because the rows
 * that they wrote on the other node arrive as changes, and SQLite checks foreign keys at commit, because a trigger's
 * child row can arrive before its parent within one transaction.
 *
 * @internal
 */
export class ApplyScope {
  private reconciledSchemaVersion: bigint | null = null
  private silenceTableReady = false

  /**
   * @param changesTable - The change log that the capture triggers write to.
   * @param guards - Who decides each trigger's guard.
   */
  constructor(
    private readonly changesTable: string,
    private readonly guards: TriggerGuardSource,
  ) {}

  /**
   * Returns what `apply` returns, once SQLite has committed the transaction in which it ran.
   *
   * @param conn - The writer connection.
   * @param apply - Writes the changes inside the transaction.
   * @returns What `apply` returns.
   * @throws Whatever `apply` throws, after SQLite rolls the transaction back, and a `ReplicationError` when a local
   * guard decision finds a trigger that writes to watched and unwatched tables.
   */
  run<T>(conn: SQLiteConnection, apply: (tx: SQLiteConnection) => Promise<T>): Promise<T>
  run<T>(
    conn: SQLiteConnection,
    apply: (tx: SQLiteConnection) => Promise<T>,
    eligible: (tx: SQLiteConnection) => Promise<boolean>,
  ): Promise<T | null>
  async run<T>(
    conn: SQLiteConnection,
    apply: (tx: SQLiteConnection) => Promise<T>,
    eligible?: (tx: SQLiteConnection) => Promise<boolean>,
  ): Promise<T | null> {
    let reconciled: bigint | null = null
    let applied = false
    const result = await conn.transaction(async tx => {
      if (eligible && !(await eligible(tx))) return null
      applied = true
      if (!this.silenceTableReady) await ensureTriggerSilenceTable(tx)
      if (this.guards === 'local') reconciled = await this.reconcileGuards(tx)
      await tx.exec('PRAGMA defer_foreign_keys = ON')
      const silenced = await insertTriggerSilence(tx)
      const value = await apply(tx)
      if (silenced) await deleteTriggerSilence(tx)
      return value
    })
    if (applied) this.silenceTableReady = true
    if (reconciled !== null) this.reconciledSchemaVersion = reconciled
    return result
  }

  private async reconcileGuards(tx: SQLiteConnection): Promise<bigint> {
    const version = await selectSchemaVersion(tx)
    if (version === this.reconciledSchemaVersion) return version
    const statements = await reconcileTriggerGuards(tx, this.changesTable)
    return statements.length === 0 ? version : selectSchemaVersion(tx)
  }
}
