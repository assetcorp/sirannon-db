import { decodeTaggedValues } from '../cdc/encoding.js'
import type { SQLiteConnection } from '../driver/types.js'
import { trustedStatement } from '../prepared-statements.js'
import { selectChangePageSql } from '../system-catalog/changes-table.js'
import {
  prepareDeleteRowColumnVersionsUpToHlc,
  prepareUpsertColumnVersions,
  type RecordedRowDelete,
  ROW_TOMBSTONE_COLUMN,
  recordRowDeletes,
  selectChangeHlcAfterSeq,
  selectChangeHlcBeforeSeq,
  selectNodeChangesAfterSeqSql,
  selectTableExists,
  updateChangeStampsAfterSeqSql,
  upsertMetaValue,
} from '../system-catalog/index.js'
import { canonicaliseForChecksum } from './canonicalise.js'
import type { HLC } from './hlc.js'
import { HLC_CLOCK_META_KEY } from './hlc-store.js'
import type { ChangeRow } from './internal-types.js'
import { declaredKey, previousRowId, type RowKey } from './row-identity.js'

interface LocalChanges {
  afterSeq: bigint
  through?: bigint
  check?: (row: ChangeRow) => Promise<void> | void
  skipsMissingTables?: boolean
}

export async function recordLocalColumnVersions(
  tx: SQLiteConnection,
  changesTable: string,
  localNodeId: string,
  { afterSeq, through, check, skipsMissingTables }: LocalChanges,
): Promise<void> {
  const select = selectNodeChangesAfterSeqSql(changesTable)
  const bounded = !!check && (through === undefined || through - afterSeq > 1n)
  const chunkSize = 256
  const stmt = await trustedStatement(tx, bounded ? selectChangePageSql(changesTable, select + ' LIMIT ?') : select)
  const upsert = prepareUpsertColumnVersions(tx, 'newer')
  const keys = new Map<string, RowKey>()
  const missingTables = new Map<string, boolean>()
  let cursor = afterSeq
  let transactionHlc: string | undefined
  let followsWrites: boolean | undefined
  let hlcAfterEnd: string | null | undefined
  while (through === undefined || cursor < through) {
    const limit = through === undefined || through - cursor > chunkSize ? chunkSize : Number(through - cursor)
    const rows = await stmt.all<ChangeRow & { lookahead?: number | bigint }>(
      cursor.toString(),
      localNodeId,
      ...(bounded ? [limit, 4 * 1024 * 1024] : []),
    )
    let deletes: RecordedRowDelete[] = []
    let passedEnd = false
    for (const row of rows) {
      if (row.lookahead) break
      const seq = BigInt(row.seq)
      if (through !== undefined && seq > through) {
        passedEnd = true
        break
      }
      cursor = seq
      const checked = check?.(row)
      if (checked) await checked
      if (row.operation === 'DDL' || row.operation === 'MIGRATION' || row.operation === 'EXPIRY') continue
      if (row.hlc !== transactionHlc) {
        followsWrites = transactionHlc === undefined ? undefined : false
        transactionHlc = row.hlc
      }
      if (skipsMissingTables) {
        const missing = missingTables.get(row.table_name) ?? !(await selectTableExists(tx, row.table_name))
        missingTables.set(row.table_name, missing)
        if (missing) continue
      }
      if (row.operation === 'DELETE') {
        if (followsWrites === undefined) {
          const previousHlc = await selectChangeHlcBeforeSeq(tx, changesTable, seq)
          followsWrites = previousHlc === null || previousHlc === row.hlc
        }
        if (followsWrites && through !== undefined && hlcAfterEnd === undefined) {
          hlcAfterEnd = await selectChangeHlcAfterSeq(tx, changesTable, through)
        }
        const { table_name: tableName, hlc, node_id: nodeId } = row
        const seesWholeTransaction = hlc !== hlcAfterEnd
        deletes.push({
          tableName,
          rowId: String(row.row_id),
          hlc,
          nodeId,
          followsWrites: followsWrites && seesWholeTransaction,
        })
        continue
      }
      followsWrites = true
      if (deletes.length > 0) {
        await recordRowDeletes(tx, deletes)
        deletes = []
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
          await (await prepareDeleteRowColumnVersionsUpToHlc(tx)).run(row.table_name, oldId, row.hlc)
          await upsert(row.table_name, oldId, [ROW_TOMBSTONE_COLUMN], row.hlc, row.node_id)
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

      await upsert(row.table_name, String(row.row_id), changedCols, row.hlc, row.node_id)
    }
    await recordRowDeletes(tx, deletes)
    if (!bounded || passedEnd || (!rows.at(-1)?.lookahead && rows.length < limit)) break
  }
}

export class StampOps {
  constructor(
    private readonly localNodeId: string,
    private readonly hlc: Pick<HLC, 'now'>,
    private readonly changesTable: string,
    private readonly check?: (row: ChangeRow) => Promise<void> | void,
  ) {}

  async stampChanges(tx: SQLiteConnection, afterSeq: bigint, txId: string, hlcValue = this.hlc.now()): Promise<void> {
    const stmt = await trustedStatement(tx, updateChangeStampsAfterSeqSql(this.changesTable))
    await stmt.run(this.localNodeId, txId, hlcValue, afterSeq.toString())
    await upsertMetaValue(tx, HLC_CLOCK_META_KEY, hlcValue)
  }

  updateColumnVersions(tx: SQLiteConnection, afterSeq: bigint, through?: bigint): Promise<void> {
    return recordLocalColumnVersions(tx, this.changesTable, this.localNodeId, {
      afterSeq,
      through,
      check: this.check,
      skipsMissingTables: true,
    })
  }
}
