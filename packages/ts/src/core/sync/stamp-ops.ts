import { decodeTaggedValues } from '../cdc/encoding.js'
import type { SQLiteConnection } from '../driver/types.js'
import { selectChangePageSql } from '../system-catalog/changes-table.js'
import {
  prepareDeleteRowColumnVersions,
  prepareUpsertNewerColumnVersion,
  selectNodeChangesAfterSeqSql,
  updateChangeStampsAfterSeqSql,
  upsertMetaValue,
} from '../system-catalog/index.js'
import { canonicaliseForChecksum } from './canonicalise.js'
import type { HLC } from './hlc.js'
import { HLC_CLOCK_META_KEY } from './hlc-store.js'
import type { ChangeRow } from './internal-types.js'
import { declaredKey, previousRowId, type RowKey } from './row-identity.js'
import { ROW_TOMBSTONE_COLUMN } from './row-writer.js'

export async function recordLocalColumnVersions(
  tx: SQLiteConnection,
  changesTable: string,
  localNodeId: string,
  afterSeq: bigint,
  check?: (row: ChangeRow) => Promise<void> | void,
  through?: bigint,
): Promise<void> {
  const select = selectNodeChangesAfterSeqSql(changesTable)
  const bounded = !!check && (through === undefined || through - afterSeq > 1n)
  const chunkSize = 256
  const stmt = await tx.prepare(bounded ? selectChangePageSql(changesTable, select + ' LIMIT ?') : select)
  const upsertStmt = await prepareUpsertNewerColumnVersion(tx)
  const keys = new Map<string, RowKey>()
  let cursor = afterSeq
  for (;;) {
    const rows = await stmt.all<ChangeRow & { lookahead?: number | bigint }>(
      cursor.toString(),
      localNodeId,
      ...(bounded ? [chunkSize, 4 * 1024 * 1024] : []),
    )
    for (const row of rows) {
      if (row.lookahead) break
      cursor = BigInt(row.seq)
      const checked = check?.(row)
      if (checked) await checked
      if (row.operation === 'DDL' || row.operation === 'MIGRATION' || row.operation === 'EXPIRY') continue
      if (row.operation === 'DELETE') {
        await upsertStmt.run(row.table_name, String(row.row_id), ROW_TOMBSTONE_COLUMN, row.hlc, row.node_id)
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
        const key = await declaredKey(tx, row.table_name, keys)
        const oldId = await previousRowId(tx, key, row.table_name, oldData, newData, String(row.row_id), row.old_data)
        if (oldId !== String(row.row_id)) {
          await (await prepareDeleteRowColumnVersions(tx)).run(row.table_name, oldId)
          await upsertStmt.run(row.table_name, oldId, ROW_TOMBSTONE_COLUMN, row.hlc, row.node_id)
        }
        for (const key of Object.keys(newData)) {
          if (
            oldId !== String(row.row_id) ||
            canonicaliseForChecksum(newData[key]) !== canonicaliseForChecksum(oldData[key])
          ) {
            changedCols.push(key)
          }
        }
      }

      for (const col of changedCols) {
        await upsertStmt.run(row.table_name, String(row.row_id), col, row.hlc, row.node_id)
      }
    }
    if (
      !bounded ||
      (through !== undefined && cursor >= through) ||
      (!rows.at(-1)?.lookahead && rows.length < chunkSize)
    )
      break
  }
}

export class StampOps {
  constructor(
    private readonly localNodeId: string,
    private readonly hlc: HLC,
    private readonly changesTable: string,
    private readonly check?: (row: ChangeRow) => Promise<void> | void,
  ) {}

  async stampChanges(tx: SQLiteConnection, afterSeq: bigint, txId: string, hlcValue = this.hlc.now()): Promise<void> {
    const stmt = await tx.prepare(updateChangeStampsAfterSeqSql(this.changesTable))
    await stmt.run(this.localNodeId, txId, hlcValue, afterSeq.toString())
    await upsertMetaValue(tx, HLC_CLOCK_META_KEY, hlcValue)
  }

  updateColumnVersions(tx: SQLiteConnection, afterSeq: bigint, through?: bigint): Promise<void> {
    return recordLocalColumnVersions(tx, this.changesTable, this.localNodeId, afterSeq, this.check, through)
  }
}
