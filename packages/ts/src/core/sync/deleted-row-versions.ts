import type { SQLiteConnection } from '../driver/types.js'
import { CHANGES_TABLE, COLUMN_VERSIONS_TABLE } from '../internal-tables.js'
import {
  deleteColumnVersionsOfDeletedRows,
  selectTableExists,
  selectVersionedDeletesUpToSeq,
  type VersionedRow,
} from '../system-catalog/index.js'
import { selectAbsentRows } from './row-presence.js'

/**
 * Deletes the column versions of every row whose latest delete is among the changes that a transaction is about to
 * delete from the change log, and keeps the entry that holds the timestamp of that delete.
 *
 * The versions stay for as long as the log holds the delete, because a node that returns to its replication group can
 * undo a delete in its log, and the restored row then needs its versions.
 *
 * @param tx - The connection of the transaction that deletes the changes.
 * @param through - The highest sequence that the transaction deletes.
 * @internal
 */
export async function deleteVersionsOfPrunedDeletes(tx: SQLiteConnection, through: bigint): Promise<void> {
  if (!(await selectTableExists(tx, COLUMN_VERSIONS_TABLE))) return
  await deleteVersionsOfAbsentRows(tx, await selectVersionedDeletesUpToSeq(tx, CHANGES_TABLE, through))
}

/**
 * Deletes the column versions of the rows that their tables do not hold, and keeps the entry that records the delete
 * of each row.
 *
 * @param tx - The connection of the transaction that deletes the versions.
 * @param rows - The deleted rows, any of which a later write can have inserted again.
 * @internal
 */
export async function deleteVersionsOfAbsentRows(tx: SQLiteConnection, rows: readonly VersionedRow[]): Promise<void> {
  const rowIds = new Map<string, string[]>()
  for (const { tableName, rowId } of rows) {
    const ofTable = rowIds.get(tableName)
    if (ofTable === undefined) rowIds.set(tableName, [rowId])
    else ofTable.push(rowId)
  }
  for (const [table, deleted] of rowIds) {
    const absent = await selectAbsentRows(tx, table, deleted)
    if (absent.length > 0) await deleteColumnVersionsOfDeletedRows(tx, table, absent)
  }
}
