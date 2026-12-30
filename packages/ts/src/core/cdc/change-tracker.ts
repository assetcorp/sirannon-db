import type { SQLiteConnection } from '../driver/types.js'
import { CDCError } from '../errors.js'
import { CHANGES_TABLE, REPLACED_ROWS_TABLE } from '../internal-tables.js'
import {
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
import type { ChangeLogGap } from './change-log-gaps.js'
import { pollChanges, readSinceTables } from './change-log-reader.js'
import { StatementCache } from './statement-cache.js'
import { triggerMixedByWatchChange } from './trigger-guards.js'
import { dropCdcTriggers, installCdcTriggers } from './trigger-sql.js'
import type { ChangeTrackerOptions } from './types.js'
import { watchTableInTransaction } from './watch-table.js'
import { WatchedSet } from './watched-set.js'

const DEFAULT_POLL_BATCH_SIZE = 1000

function later(a: bigint, b: bigint): bigint {
  return a > b ? a : b
}

/**
 * Records every insert, update, and delete on each table that you watch as a row in the change log, so that subscribers and replication can consume the changes in order.
 *
 * Once you watch each table that you want to capture, you can pass the tracker to a replication engine.
 *
 * @public
 */
export class ChangeTracker {
  /** The ranges of sequences that primaries skip, as the log holds them at the last read. @internal */
  gaps: readonly ChangeLogGap[] = []
  private readonly watched = new WatchedSet()
  private lastSeq = 0n
  private startSeq: bigint | null = null
  private readonly changesTable: string
  private readonly pollBatchSize: number
  private changesTableReady = false
  private changesTableEnsured = false
  private readonly stmtCache = new StatementCache()
  private lastPollAtTxBoundary = true
  private watchQueue: Promise<void> = Promise.resolve()

  constructor(options?: ChangeTrackerOptions) {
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
   * for a caller that reloads the table's rows and watches it again afterwards. It also drops the triggers that an
   * earlier process left on a table that this tracker has yet to watch.
   *
   * @param conn - The writer connection on which the tracker drops the triggers.
   * @param table - The name of the table, in any letter case.
   * @throws {@link CDCError} when the name has a form that trigger SQL cannot hold.
   * @internal
   */
  async stopCapturing(conn: SQLiteConnection, table: string): Promise<void> {
    assertCaptureIdentifier(table, 'table name')
    const stored = this.watchedTableNamed(table) ?? (await selectOrdinaryTableName(conn, table)) ?? table
    await dropCdcTriggers(conn, stored)
    if (await selectTableExists(conn, REPLACED_ROWS_TABLE)) await deleteReplacedRowsOfTable(conn, stored)
    this.watched.remove(stored)
  }

  /**
   * Moves a watched table's change capture to its new name after `ALTER TABLE ... RENAME TO`, inside the transaction
   * that renamed it, so that every later write to the table records the new name.
   *
   * @param conn - The writer connection, inside the transaction that renamed the table.
   * @param from - The table's name before the rename, in any letter case.
   * @param to - The table's name after the rename.
   * @returns A promise that settles once the new triggers exist. The method leaves a table that the tracker does not
   * watch as it is.
   * @internal
   */
  async followRename(conn: SQLiteConnection, from: string, to: string): Promise<void> {
    const watched = this.watchedTableNamed(from)
    if (watched === undefined) return
    await dropCdcTriggers(conn, watched)
    await deleteReplacedRowsOfTable(conn, watched)
    const stored = (await selectOrdinaryTableName(conn, to)) ?? to
    assertCaptureIdentifier(stored, 'table name')
    const shape = await this.readShape(conn, stored)
    await installCdcTriggers(conn, this.changesTable, stored, shape)
    this.watched.remove(watched)
    this.watched.add(stored, shape)
  }

  /**
   * Stops watching a table inside the transaction that dropped it, so that a table that a later statement creates or
   * renames under the same name keeps its change capture after the commit. SQLite drops the table's triggers with it.
   *
   * @param conn - The writer connection, inside the transaction that dropped the table.
   * @param table - The dropped table's name, in any letter case.
   * @returns A promise that settles once the tracker holds no record of the table.
   * @internal
   */
  async forgetDroppedTable(conn: SQLiteConnection, table: string): Promise<void> {
    const watched = this.watchedTableNamed(table)
    if (watched === undefined) return
    await deleteReplacedRowsOfTable(conn, watched)
    this.watched.remove(watched)
  }

  /**
   * Returns a function that restores the watched tables and their capture shapes to what the tracker holds at this
   * call, for a caller whose transaction can roll back.
   *
   * @returns The function.
   * @internal
   */
  restorePoint(): () => void {
    return this.watched.restorePoint()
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
    await this.readSubscribersNeedAfter(conn)
    if (!(await this.changeLogReady(conn))) return []
    const result = await pollChanges(conn, this.stmtCache, this.changesTable, this.lastSeq, this.pollBatchSize)
    if (result === null) {
      this.lastPollAtTxBoundary = true
      return []
    }

    this.lastPollAtTxBoundary = result.atTxBoundary
    this.lastSeq = result.lastSeq
    if (result.unreadable) throw result.unreadable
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

  /**
   * Returns the sequence above which the subscribers need every change, or `null` when the next poll has to read it
   * from the log because the tracker gains its first subscriber.
   *
   * @internal
   */
  get subscribersNeedAfter(): bigint | null {
    return this.startSeq === null ? null : later(this.startSeq, this.lastSeq)
  }

  /** @internal */
  async readSubscribersNeedAfter(conn: SQLiteConnection): Promise<bigint> {
    if (this.startSeq === null) {
      const ready = await this.changeLogReady(conn)
      const assigned = ready ? await selectMaxAssignedChangeSeq(conn, this.changesTable) : 0n
      this.startSeq ??= assigned
    }
    return later(this.startSeq, this.lastSeq)
  }

  /**
   * Records the sequence above which the subscribers need every change.
   *
   * @param seq - The sequence, or `null` when the next poll has to read it from the log.
   * @internal
   */
  startSubscribersAfter(seq: bigint | null): void {
    this.startSeq = seq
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
    this.startSeq = this.lastSeq
    this.lastPollAtTxBoundary = true
  }

  /** @internal */
  get changeLogTable(): string {
    return this.changesTable
  }

  /** @internal */
  get watchedTables(): ReadonlySet<string> {
    return this.watched.names
  }

  /** @internal */
  async changeLogReady(conn: SQLiteConnection): Promise<boolean> {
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
