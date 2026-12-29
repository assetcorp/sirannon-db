import type { SQLiteConnection } from '../driver/types.js'
import { CHANGES_TABLE, COLUMN_VERSIONS_TABLE } from '../internal-tables.js'
import {
  deleteColumnVersionsBeforeLoggedDeletes,
  deleteColumnVersionsBeforeRowDeletes,
  selectConvertedRowDeletesUpToSeq,
  selectTableExists,
} from '../system-catalog/index.js'

/**
 * Deletes the column versions from before each delete that a transaction is about to remove from the change log, and
 * keeps the entry that holds the timestamp of the row's latest delete.
 *
 * The versions stay for as long as the log holds the delete, because a node that returns to its replication group can
 * undo a delete in its log, and the restored row then needs its versions. When a later write inserts the row again,
 * the versions of that write have later timestamps, so they stay too.
 *
 * @param tx - The connection of the transaction that deletes the changes.
 * @param through - The highest sequence that the transaction deletes.
 * @internal
 */
export async function deleteVersionsOfPrunedDeletes(tx: SQLiteConnection, through: bigint): Promise<void> {
  if (!(await selectTableExists(tx, COLUMN_VERSIONS_TABLE))) return
  await deleteColumnVersionsBeforeLoggedDeletes(tx, CHANGES_TABLE, through)
  await deleteColumnVersionsBeforeRowDeletes(tx, await selectConvertedRowDeletesUpToSeq(tx, CHANGES_TABLE, through))
}
