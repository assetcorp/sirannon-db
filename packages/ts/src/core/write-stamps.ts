import { replaceEarlierTriggers, tablesWithEarlierTriggers } from './cdc/trigger-upgrade.js'
import type { SQLiteConnection } from './driver/types.js'
import { CDC_TRIGGER_PREFIX, CHANGES_TABLE } from './internal-tables.js'
import { asQueryError } from './query-executor.js'
import { type StampStatement, SyncStamper } from './sync/stamper.js'
import { selectCaptureTriggers } from './system-catalog/capture-triggers.js'
import { runInSavepoint, type WriterTransactionRunner } from './writer-transaction.js'

/**
 * Stamps the changes of every local write with the identity and the clock of this database. On a file that holds
 * change-capture triggers when the database opens it, the first write has stamps. On any other file, writes have stamps
 * once a caller asks for the stamper.
 *
 * @internal
 */
export class WriteStamps {
  private current: SyncStamper | null = null
  private capturedInFile = false
  private holdsEarlierTriggers = false

  constructor(
    private readonly acquireWriter: () => SQLiteConnection,
    private readonly beforeFirstStamp: () => void,
  ) {}

  /**
   * Reads whether the file holds change-capture triggers, and replaces the triggers of an earlier version of Sirannon.
   *
   * @param replicated - Whether a replication group owns the triggers, in which case the method leaves them as they are.
   * @returns A promise that settles once the method has read the triggers.
   */
  async noteCapturedTables(replicated: boolean): Promise<void> {
    const triggers = await selectCaptureTriggers(this.acquireWriter(), CDC_TRIGGER_PREFIX, CHANGES_TABLE)
    this.capturedInFile = triggers.length > 0
    this.holdsEarlierTriggers = !replicated && tablesWithEarlierTriggers(triggers).length > 0
    await this.upgradeTriggers()
  }

  /**
   * Replaces the change-capture triggers of an earlier version of Sirannon, outside any transaction. When SQLite refuses
   * the replacement, the next write calls this again, and the triggers in the file record that write until then.
   *
   * @returns A promise that settles after the replacement or its refusal.
   */
  async upgradeTriggers(): Promise<void> {
    if (!this.holdsEarlierTriggers) return
    try {
      await this.acquireWriter().transaction(async tx => {
        const triggers = await selectCaptureTriggers(tx, CDC_TRIGGER_PREFIX, CHANGES_TABLE)
        await replaceEarlierTriggers(tx, CHANGES_TABLE, tablesWithEarlierTriggers(triggers))
      })
      this.holdsEarlierTriggers = false
    } catch {}
  }

  /** Returns whether the file holds change-capture triggers when the database opens it. */
  get fileCaptures(): boolean {
    return this.capturedInFile
  }

  /** Returns whether the next write needs stamps. */
  get active(): boolean {
    return this.current !== null || this.capturedInFile
  }

  /** Returns the stamper, or `null` before the first write or call that needs it. */
  get stamper(): SyncStamper | null {
    return this.current
  }

  /**
   * Returns the stamper, which the first call creates.
   *
   * @returns The stamper.
   */
  async ensure(): Promise<SyncStamper> {
    this.beforeFirstStamp()
    await this.upgradeTriggers()
    this.current ??= await SyncStamper.init(this.acquireWriter())
    return this.current
  }

  /**
   * Creates the stamper for a write that needs it. The caller holds the writer and calls this before it opens the
   * transaction, so that the file keeps the identity when the write rolls back.
   *
   * @param sql - The statement that the caller executes next, which an error from SQLite reports.
   * @returns A promise to await before the write, or `null` when the write can start at once.
   */
  prepare(sql: string): Promise<SyncStamper> | null {
    if (!this.holdsEarlierTriggers && (this.current !== null || !this.capturedInFile)) return null
    return this.ensure().catch((error: unknown) => {
      throw asQueryError(error, sql)
    })
  }

  /** Returns the first statement of a stamped write, or `null` when the write needs no stamps. */
  opening(): StampStatement | null {
    return this.current?.openingStatement() ?? null
  }

  /**
   * Returns the last statements of a stamped write.
   *
   * @param options - Set `persistClock` to `false` for every unit of a group but the last.
   * @returns The statements, or `null` when the write needs no stamps.
   */
  closing(options?: { persistClock?: boolean }): readonly StampStatement[] | null {
    return this.current?.stampStatements(options) ?? null
  }

  /**
   * Stamps the changes of other processes at the start of a transaction.
   *
   * @param txConn - The connection inside the transaction.
   * @param runInTransaction - The function that opens the transaction. For a savepoint, the enclosing transaction
   * applies the stamps.
   * @returns A promise to await, or `null` when there is nothing to stamp.
   */
  open(txConn: SQLiteConnection, runInTransaction: WriterTransactionRunner): Promise<void> | null {
    if (this.current === null || runInTransaction === runInSavepoint) return null
    return this.current.openStamps(txConn)
  }

  /**
   * Stamps the changes of a transaction before it commits.
   *
   * @param txConn - The connection inside the transaction.
   * @param runInTransaction - The function that opens the transaction. For a savepoint, the enclosing transaction
   * applies the stamps.
   * @returns A promise to await, or `null` when there is nothing to stamp.
   */
  close(txConn: SQLiteConnection, runInTransaction: WriterTransactionRunner): Promise<void> | null {
    if (this.current === null || runInTransaction === runInSavepoint) return null
    return this.current.applyStamps(txConn)
  }
}
