import type { RecordedRowDelete, VersionedRow } from '../../system-catalog/index.js'
import type { Version, VersionWriteMode } from './row-versions.js'

/**
 * Describes one write to a row, for the versions of the columns that it changed.
 *
 * @internal
 */
export interface VersionedWrite extends VersionedRow {
  /** The columns that the write changed. */
  readonly written: readonly string[]
  /** Every column of the table that change capture records. */
  readonly tableColumns: readonly string[]
  readonly version: Version
}

/**
 * Reads and records the version of each column of each row inside one transaction, whichever tables hold them.
 *
 * @internal
 */
export interface ColumnVersions {
  /** Returns the latest timestamp among the versions of every row, or `null` when the database holds none. */
  latestHlc(): Promise<string | null>
  /** Returns the latest timestamp among the versions of one row and of its delete, or `null` when it has none. */
  latestRowHlc(row: VersionedRow): Promise<string | null>
  /**
   * Reads what the caller needs to change some rows, so that one read covers all of them. Changes from `notBefore` on
   * that leave most of a row's versions in place need less than others, for which `notBefore` is `null`.
   */
  prepare(rows: Iterable<VersionedRow>, notBefore: string | null): Promise<void>
  /** Records a write to a row. */
  recordWrite(write: VersionedWrite, mode: VersionWriteMode): Promise<void>
  /** Records the deletes of this node, and keeps the versions from before the transactions that made them. */
  recordDeletes(deletes: readonly RecordedRowDelete[]): Promise<void>
  /** Records the delete of a row that this node does not hold, unless a later one is there. */
  recordAbsentDelete(row: VersionedRow, version: Version): Promise<void>
  /** Replaces the versions of a row with that of its delete. */
  replaceWithDelete(row: VersionedRow, version: Version): Promise<void>
  /** Replaces the versions of a row up to a timestamp with that of its delete, once this node has changed its key. */
  replaceOlderWithDelete(row: VersionedRow, version: Version): Promise<void>
  /** Writes what the calls above recorded. */
  flush(): Promise<void>
  /** Deletes every version stamped later than a timestamp. */
  deleteAfterHlc(hlc: string): Promise<void>
  /** Deletes every version. */
  deleteAll(): Promise<void>
  /** Deletes the versions from before each delete that the change log holds up to a sequence. */
  deleteBeforeLoggedDeletes(throughSeq: bigint): Promise<void>
  /** Returns whether any row of a table has a version. */
  holdsTable(table: string): Promise<boolean>
  /**
   * Moves the versions of a renamed table to its new name, without those from before a delete, and deletes the versions
   * of a dropped table with that name. When the renamed table has no versions, those of the dropped table stay, so
   * that they apply to a table that the application rebuilds.
   */
  renameTable(from: string, to: string): Promise<void>
  /** Moves the versions of a renamed column to its new name. */
  renameColumn(table: string, from: string, to: string): Promise<void>
  /** Deletes the versions of a dropped column. */
  dropColumn(table: string, column: string): Promise<void>
  /** Deletes the versions of a dropped table. */
  dropTable(table: string): Promise<void>
}
