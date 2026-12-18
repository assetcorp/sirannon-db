import type { PageStatement, PageStatementResult } from '../driver/pages.js'
import { rowCountsOf, withRowCounts } from '../driver/row-counts.js'
import type { SQLiteConnection } from '../driver/types.js'
import { CHANGES_TABLE } from '../internal-tables.js'
import { execute } from '../query-executor.js'
import { checkLoggedChange } from '../sync/logged-change.js'
import { PkResolver } from '../sync/pk.js'
import { StampOps } from '../sync/stamp-ops.js'
import { selectMaxChangeSeq } from '../system-catalog/changes-table.js'
import { selectSchemaVersion } from '../system-catalog/schema-objects.js'

/**
 * Executes one statement and records its changes inside the primary's open transaction.
 * @param tx - The writer connection. The primary checks its authority before it commits.
 * @param input - The statement, schema version, and stamp for this transaction.
 * @returns The result and change log positions, or null before any write if the schema has changed.
 * @internal
 */
export async function executePageStatement(
  tx: SQLiteConnection,
  input: PageStatement,
): Promise<PageStatementResult | null> {
  const cursor = await selectMaxChangeSeq(tx)
  if ((await selectSchemaVersion(tx)) !== input.schemaVersion) return null
  const result = await execute(tx, input.sql, input.params)
  try {
    const through = await selectMaxChangeSeq(tx)
    let wideThrough = 0n
    if (through !== cursor) {
      const keys = new PkResolver(tx)
      const noteWide = (seq: bigint) => {
        wideThrough = seq
      }
      const stamp = new StampOps(input.nodeId, { now: () => input.timestamp }, CHANGES_TABLE, row =>
        checkLoggedChange(row, keys, input.maxChangeBytes, noteWide),
      )
      await stamp.stampChanges(tx, cursor, input.txId)
      await stamp.updateColumnVersions(tx, cursor, through)
    }
    return { ...result, through, wideThrough }
  } catch (error) {
    throw withRowCounts(error, rowCountsOf(result))
  }
}
