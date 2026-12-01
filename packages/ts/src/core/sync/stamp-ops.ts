import { decodeTaggedValues } from '../cdc/encoding.js'
import type { SQLiteConnection } from '../driver/types.js'
import {
  prepareUpsertNewerColumnVersion,
  selectNodeChangesAfterSeqSql,
  updateChangeStampsAfterSeqSql,
  upsertMetaValue,
} from '../system-catalog/index.js'
import { canonicaliseForChecksum } from './canonicalise.js'
import type { HLC } from './hlc.js'
import { HLC_CLOCK_META_KEY } from './hlc-store.js'
import type { ChangeRow } from './internal-types.js'
import { ROW_TOMBSTONE_COLUMN } from './row-writer.js'

export async function recordLocalColumnVersions(
  tx: SQLiteConnection,
  changesTable: string,
  localNodeId: string,
  afterSeq: bigint,
  check?: (row: ChangeRow) => Promise<void> | void,
): Promise<void> {
  const selectStmt = await tx.prepare(selectNodeChangesAfterSeqSql(changesTable))
  const rows = (await selectStmt.all(afterSeq.toString(), localNodeId)) as ChangeRow[]

  for (const row of rows) {
    const checked = check?.(row)
    if (checked) await checked
    if (row.operation === 'DDL' || row.operation === 'MIGRATION') continue
    if (row.operation === 'DELETE') {
      const tombstoneStmt = await prepareUpsertNewerColumnVersion(tx)
      await tombstoneStmt.run(row.table_name, String(row.row_id), ROW_TOMBSTONE_COLUMN, row.hlc, row.node_id)
      continue
    }

    const oldData = row.old_data ? (decodeTaggedValues(JSON.parse(row.old_data)) as Record<string, unknown>) : {}
    const newData = row.new_data ? (decodeTaggedValues(JSON.parse(row.new_data)) as Record<string, unknown>) : {}
    const changedCols: string[] = []

    if (row.operation === 'INSERT') {
      for (const key of Object.keys(newData)) {
        changedCols.push(key)
      }
    } else {
      for (const key of Object.keys(newData)) {
        if (canonicaliseForChecksum(newData[key]) !== canonicaliseForChecksum(oldData[key])) {
          changedCols.push(key)
        }
      }
    }

    const upsertStmt = await prepareUpsertNewerColumnVersion(tx)

    for (const col of changedCols) {
      await upsertStmt.run(row.table_name, String(row.row_id), col, row.hlc, row.node_id)
    }
  }
}

export class StampOps {
  constructor(
    private readonly localNodeId: string,
    private readonly hlc: HLC,
    private readonly changesTable: string,
    private readonly check?: (row: ChangeRow) => Promise<void> | void,
  ) {}

  async stampChanges(tx: SQLiteConnection, afterSeq: bigint, txId: string): Promise<void> {
    const hlcValue = this.hlc.now()
    const stmt = await tx.prepare(updateChangeStampsAfterSeqSql(this.changesTable))
    await stmt.run(this.localNodeId, txId, hlcValue, afterSeq.toString())
    await upsertMetaValue(tx, HLC_CLOCK_META_KEY, hlcValue)
  }

  updateColumnVersions(tx: SQLiteConnection, afterSeq: bigint): Promise<void> {
    return recordLocalColumnVersions(tx, this.changesTable, this.localNodeId, afterSeq, this.check)
  }
}
