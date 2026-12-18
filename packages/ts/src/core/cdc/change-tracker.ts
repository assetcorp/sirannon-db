import type { SQLiteConnection } from '../driver/types.js'
import { CDCError } from '../errors.js'
import { CHANGES_TABLE } from '../internal-tables.js'
import {
  deleteAllReplacedRows,
  deleteChangesBeforeUpToSeqSql,
  deleteReplacedRowsOfTable,
  ensureChangesTable,
  ensureReplacedRowsTable,
  selectMaxAssignedChangeSeq,
  selectMinChangeSeqSql,
  selectOrdinaryTableName,
  selectTableExists,
} from '../system-catalog/index.js'
import type { ChangeEvent } from '../types.js'
import { assertCaptureIdentifier, type CaptureShape, readCaptureShape, sameCaptureShape } from './capture-shape.js'
import { pollChanges, readSinceTables } from './change-log-reader.js'
import { PruneBoundaries, type PruneBoundarySource, seqBoundFor } from './prune-boundaries.js'
import { StatementCache } from './statement-cache.js'
import { triggerMixedByWatchChange } from './trigger-guards.js'
import { dropCdcTriggers, installCdcTriggers } from './trigger-sql.js'
import type { ChangeTrackerOptions } from './types.js'
import { watchTableInTransaction } from './watch-table.js'
import { WatchedSet } from './watched-set.js'

/** How long the change log keeps a change when the tracker's options set no retention, which is one hour. @internal */
export const DEFAULT_CHANGE_LOG_RETENTION_MS = 3_600_000
const DEFAULT_POLL_BATCH_SIZE = 1000

/**
 * Records every insert, update, and delete on each table that you watch as a row in the change log, so that subscribers and replication can consume the changes in order.
 *
 * Once you watch each table that you want to capture, you can pass the tracker to a replication engine.
 *
 * @public
 */
export class ChangeTracker {
  private readonly watched = new WatchedSet()
  private lastSeq = 0n
  private readonly retentionMs: number
  private readonly changesTable: string
  private readonly pollBatchSize: number
  private changesTableReady = false
  private changesTableEnsured = false
  private readonly stmtCache = new StatementCache()
  private readonly pruneBoundaries = new PruneBoundaries()
  private lastPollAtTxBoundary = true
  private watchQueue: Promise<void> = Promise.resolve()

  constructor(options?: ChangeTrackerOptions) {
    this.retentionMs = options?.retention ?? DEFAULT_CHANGE_LOG_RETENTION_MS
    this.changesTable = options?.changesTable ?? CHANGES_TABLE
    this.pollBatchSize = options?.pollBatchSize ?? DEFAULT_POLL_BATCH_SIZE

    assertCaptureIdentifier(this.changesTable, 'changes table name')
  }

  /**
   * Installs change-capture triggers on a table, so that every later write to it adds a row to the change log.
   *
   * The tracker matches the name to an ordinary table as SQLite does, ignoring the case of ASCII letters, and records every change under the name that the schema stores. A name that matches no ordinary table, such as the name of a view or a virtual table, fails with `CDC_ERROR`. The tracker queues each call behind the one before it, so concurrent calls on one connection never open overlapping transactions.
   *
   * @param conn - The writer connection on which the tracker creates the triggers.
   * @param table - The name of the table to watch.
   */
  watch(conn: SQLiteConnection, table: string): Promise<void> {
    const watching = this.watchQueue.then(() => this.watchNow(conn, table))
    this.watchQueue = watching.catch(() => {})
    return watching
  }

  private async watchNow(conn: SQLiteConnection, requested: string): Promise<void> {
    await this.ensureChangesTable(conn)
    const { table, shape } = await conn.transaction(tx => watchTableInTransaction(tx, this.changesTable, requested))
    this.watched.add(table, shape)
  }

  /**
   * Installs change tracking inside the transaction that creates a table.
   *
   * @param conn - The connection that created the table.
   * @param requested - The table to watch.
   * @returns A function that restores the tracking state after a rollback.
   * @internal
   */
  async watchCreatedTable(conn: SQLiteConnection, requested: string): Promise<() => void> {
    await ensureReplacedRowsTable(conn)
    const { table, shape } = await watchTableInTransaction(conn, this.changesTable, requested)
    const previous = this.watched.get(table)
    this.watched.add(table, shape)
    return () => {
      if (previous) this.watched.add(table, previous.shape)
      else this.watched.remove(table)
    }
  }

  /**
   * Drops a table's change-capture triggers and removes the table from the watched set.
   *
   * @param conn - The writer connection on which the tracker drops the triggers.
   * @param table - The name of the table to stop watching, in any letter case.
   */
  async unwatch(conn: SQLiteConnection, table: string): Promise<void> {
    const watched = this.watchedTableNamed(table)
    if (watched === undefined) return
    const mixed = await triggerMixedByWatchChange(conn, this.changesTable, watched, false)
    if (mixed !== null) throw new CDCError(mixed)
    await this.stopCapturing(conn, watched)
  }

  /**
   * Drops a table's change-capture triggers and removes it from the watched set, as {@link ChangeTracker.unwatch} does,
   * for a caller that reloads the table's rows and watches it again afterwards.
   *
   * @param conn - The writer connection on which the tracker drops the triggers.
   * @param table - The name of the table, in any letter case.
   * @internal
   */
  async stopCapturing(conn: SQLiteConnection, table: string): Promise<void> {
    const watched = this.watchedTableNamed(table)
    if (watched === undefined) return
    await dropCdcTriggers(conn, watched)
    await deleteReplacedRowsOfTable(conn, watched)
    this.watched.remove(watched)
  }

  /**
   * Moves a watched table's change capture to its new name after `ALTER TABLE ... RENAME TO`, inside the transaction
   * that renamed it, so that every later write to the table records the new name.
   *
   * @param conn - The writer connection, inside the transaction that renamed the table.
   * @param from - The table's name before the rename, in any letter case.
   * @param to - The table's name after the rename.
   * @returns The call that restores the tracker's record of the old name, which the caller makes when the transaction
   * rolls back, or `null` when the tracker watched no table of the old name.
   * @internal
   */
  async followRename(conn: SQLiteConnection, from: string, to: string): Promise<(() => void) | null> {
    const watched = this.watchedTableNamed(from)
    const previous = watched === undefined ? undefined : this.watched.get(watched)
    if (watched === undefined || previous === undefined) return null
    await dropCdcTriggers(conn, watched)
    await deleteReplacedRowsOfTable(conn, watched)
    const stored = (await selectOrdinaryTableName(conn, to)) ?? to
    assertCaptureIdentifier(stored, 'table name')
    const shape = await this.readShape(conn, stored)
    await installCdcTriggers(conn, this.changesTable, stored, shape)
    this.watched.remove(watched)
    this.watched.add(stored, shape)
    return () => {
      this.watched.remove(stored)
      this.watched.add(watched, previous.shape)
    }
  }

  /**
   * Stops watching a table inside the transaction that dropped it, so that a table that a later statement creates or
   * renames under the same name keeps its change capture after the commit. SQLite drops the table's triggers with it.
   *
   * @param conn - The writer connection, inside the transaction that dropped the table.
   * @param table - The dropped table's name, in any letter case.
   * @returns The call that restores the tracker's record of the table, which the caller makes when the transaction
   * rolls back, or `null` when the tracker watched no table of that name.
   * @internal
   */
  async forgetDroppedTable(conn: SQLiteConnection, table: string): Promise<(() => void) | null> {
    const watched = this.watchedTableNamed(table)
    const previous = watched === undefined ? undefined : this.watched.get(watched)
    if (watched === undefined || previous === undefined) return null
    await deleteReplacedRowsOfTable(conn, watched)
    this.watched.remove(watched)
    return () => this.watched.add(watched, previous.shape)
  }

  /**
   * Returns the stored name of the watched table that a name refers to, ignoring the case of ASCII letters as SQLite does.
   *
   * @param table - The name to look up.
   * @returns The stored name, or `undefined` when the tracker watches no such table.
   * @internal
   */
  watchedTableNamed(table: string): string | undefined {
    return this.watched.named(table)
  }

  /**
   * Returns the current capture shape of a table and records the table as watched with that shape, without creating,
   * dropping, or checking any trigger, for a table whose triggers another tracker or an earlier process installed.
   *
   * @param conn - The connection to read the schema through.
   * @param table - The stored name of the table.
   * @returns The shape, whose column list is empty when the table does not exist, in which case the method records
   * nothing.
   * @throws {@link CDCError} when a column name has a form that trigger SQL cannot hold.
   * @internal
   */
  async adoptTable(conn: SQLiteConnection, table: string): Promise<CaptureShape> {
    assertCaptureIdentifier(table, 'table name')
    const shape = await this.readShape(conn, table)
    if (shape.columns.length > 0) this.watched.add(table, shape)
    return shape
  }

  /**
   * Rebuilds the change-capture triggers on `conn` for every watched table
   * whose columns or unique keys have changed, without opening a nested transaction.
   *
   * Call it after a DDL statement inside an open transaction, so that the next
   * write in that transaction records the new columns in `new_data`. You can
   * also call it outside a transaction, in which case SQLite commits each
   * `CREATE TRIGGER` and `DROP TRIGGER` statement separately. The method skips
   * a watched table that no longer exists, and it leaves that table's entry for
   * `pruneDroppedTables` to remove after the commit. A
   * driver error or an invalid column name propagates to the caller, so that
   * the caller can roll back its transaction.
   *
   * @param conn - The writer connection, which can hold an open transaction.
   * @param rebuilt - The watched tables whose triggers the caller dropped, which the method installs again whether or not their shape changed.
   * @internal
   */
  async refreshAllTriggersUsingConnection(conn: SQLiteConnection, rebuilt?: ReadonlySet<string>): Promise<void> {
    for (const table of Array.from(this.watched.names)) {
      const existing = this.watched.get(table)
      if (!existing) continue

      const shape = await this.readShape(conn, table)
      if (shape.columns.length === 0) continue
      if (rebuilt?.has(table) !== true && sameCaptureShape(existing.shape, shape)) continue

      await dropCdcTriggers(conn, table)
      await installCdcTriggers(conn, this.changesTable, table, shape)
      this.watched.add(table, shape)
    }
  }

  /**
   * Drops the change-capture triggers of each named table that the tracker
   * watches, and removes that table from the watched set.
   *
   * Call it once a transaction that drops watched tables commits, and skip the
   * call when that transaction rolls back. The method skips each table outside
   * the watched set and issues `DROP TRIGGER IF EXISTS`, so a second call leaves
   * the same state. When one transaction drops a table and creates another with
   * the same name, `refreshAllTriggersUsingConnection` can
   * install triggers on the new table. This method drops those triggers too, so
   * you have to call `watch` again for the new table.
   *
   * @internal
   */
  async pruneDroppedTables(conn: SQLiteConnection, tables: readonly string[]): Promise<void> {
    for (const named of tables) {
      const table = this.watchedTableNamed(named)
      if (table === undefined) {
        continue
      }
      await dropCdcTriggers(conn, table)
      await deleteReplacedRowsOfTable(conn, table)
      this.watched.remove(table)
    }
  }

  /** @internal */
  async poll(conn: SQLiteConnection): Promise<ChangeEvent[]> {
    if (!(await this.changeLogReady(conn))) return []
    const result = await pollChanges(conn, this.stmtCache, this.changesTable, this.lastSeq, this.pollBatchSize)
    if (result === null) {
      this.lastPollAtTxBoundary = true
      return []
    }

    this.lastPollAtTxBoundary = result.atTxBoundary
    this.lastSeq = result.lastSeq

    return result.events
  }

  /** @internal */
  get pollEndedAtTxBoundary(): boolean {
    return this.lastPollAtTxBoundary
  }

  /**
   * Returns the sequence number of the last change that the tracker polled or skipped with `seekToLatest`, so live subscribers receive only later changes.
   *
   * @internal
   */
  get cursor(): bigint {
    return this.lastSeq
  }

  /** @internal */
  async readSinceTables(
    conn: SQLiteConnection,
    tables: readonly string[],
    afterSeq: bigint,
    upToSeq: bigint,
    limit: number,
  ): Promise<ChangeEvent[]> {
    if (tables.length === 0) return []
    if (!(await this.changeLogReady(conn))) return []

    const stored = tables.map(table => this.watchedTableNamed(table) ?? table)
    return readSinceTables(conn, this.stmtCache, this.changesTable, stored, afterSeq, upToSeq, limit)
  }

  /**
   * Returns the lowest sequence number in the change log, or `null` when the log is empty or missing.
   *
   * @internal
   */
  async getMinSeq(conn: SQLiteConnection): Promise<bigint | null> {
    if (!(await this.changeLogReady(conn))) return null

    const stmt = await this.stmtCache.get(conn, 'min_seq', selectMinChangeSeqSql(this.changesTable))
    const row = (await stmt.get()) as { seq?: unknown } | undefined
    const seq = row?.seq
    if (seq === undefined || seq === null) return null
    return typeof seq === 'bigint' ? seq : BigInt(String(seq))
  }

  /** @internal */
  async seekToLatest(conn: SQLiteConnection): Promise<void> {
    this.changesTableReady = false
    const ready = await this.changeLogReady(conn)
    this.lastSeq = ready ? await selectMaxAssignedChangeSeq(conn, this.changesTable) : 0n
    this.lastPollAtTxBoundary = true
  }

  /** @internal */
  async cleanup(conn: SQLiteConnection): Promise<number> {
    if (!(await this.changeLogReady(conn))) return 0

    const cutoff = Date.now() / 1000 - this.retentionMs / 1000
    const seqBound = this.computeSeqBound()
    const stmt = await this.stmtCache.get(conn, 'cleanup_coordinated', deleteChangesBeforeUpToSeqSql(this.changesTable))
    const result = await stmt.run(cutoff, seqBound.toString())
    if (this.watched.size > 0) await deleteAllReplacedRows(conn)
    return result.changes
  }

  /** @internal */
  setPruneBoundary(source: PruneBoundarySource, seq: bigint): void {
    this.pruneBoundaries.set(source, seq)
  }

  /** @internal */
  clearPruneBoundary(source: PruneBoundarySource): void {
    this.pruneBoundaries.clear(source)
  }

  /**
   * Registers a function that the tracker calls when a prune boundary moves, so that a change feed prunes again.
   *
   * @internal
   */
  onPruneBoundaryChange(listener: () => void): () => void {
    return this.pruneBoundaries.onChange(listener)
  }

  /** @internal */
  get changeLogTable(): string {
    return this.changesTable
  }

  /** @internal */
  get watchedTables(): ReadonlySet<string> {
    return this.watched.names
  }

  private computeSeqBound(): bigint {
    return seqBoundFor(this.pruneBoundaries.lowest(), this.lastSeq)
  }

  private async changeLogReady(conn: SQLiteConnection): Promise<boolean> {
    if (!this.changesTableReady && (await selectTableExists(conn, this.changesTable))) {
      this.changesTableReady = true
    }
    return this.changesTableReady
  }

  private async ensureChangesTable(conn: SQLiteConnection): Promise<void> {
    if (this.changesTableEnsured) return
    await ensureChangesTable(conn, this.changesTable)
    await ensureReplacedRowsTable(conn)
    this.changesTableEnsured = true
    this.changesTableReady = true
  }

  private async readShape(conn: SQLiteConnection, table: string): Promise<CaptureShape> {
    const shape = await readCaptureShape(conn, table)
    for (const col of shape.columns) {
      assertCaptureIdentifier(col, `column name in table '${table}'`)
    }
    return shape
  }
}
