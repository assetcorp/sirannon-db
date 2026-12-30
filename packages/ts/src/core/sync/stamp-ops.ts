import { decodeLoggedRow, UnreadableChangeError } from '../cdc/logged-row.js'
import type { SQLiteConnection } from '../driver/types.js'
import { trustedStatement } from '../prepared-statements.js'
import { selectChangePageSql } from '../system-catalog/changes-table.js'
import {
  type RecordedRowDelete,
  selectChangeHlcAfterSeq,
  selectChangeHlcBeforeSeq,
  selectNodeChangesAfterSeqSql,
  selectTableExists,
  TABLE_XINFO_HIDDEN,
  tableColumnsWithGenerated,
  updateChangeStampsAfterSeqSql,
  upsertMetaValue,
  type VersionedRow,
} from '../system-catalog/index.js'
import { canonicaliseForChecksum } from './canonicalise.js'
import { ensureColumnVersions } from './column-versions/open.js'
import type { HLC } from './hlc.js'
import { HLC_CLOCK_META_KEY } from './hlc-store.js'
import type { ChangeRow } from './internal-types.js'
import { declaredKey, previousRowId, type RowKey } from './row-identity.js'

const ROWS_PER_READ = 256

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
  const stmt = await trustedStatement(tx, bounded ? selectChangePageSql(changesTable, select + ' LIMIT ?') : select)
  const versions = await ensureColumnVersions(tx)
  const keys = new Map<string, RowKey>()
  const missingTables = new Map<string, boolean>()
  let cursor = afterSeq
  let transactionHlc: string | undefined
  let followsWrites: boolean | undefined
  let hlcAfterEnd: string | null | undefined
  while (through === undefined || cursor < through) {
    const limit = through === undefined || through - cursor > ROWS_PER_READ ? ROWS_PER_READ : Number(through - cursor)
    const rows = await stmt.all<ChangeRow & { lookahead?: number | bigint }>(
      cursor.toString(),
      localNodeId,
      ...(bounded ? [limit, 4 * 1024 * 1024] : []),
    )
    let deletes: RecordedRowDelete[] = []
    let passedEnd = false
    for (const [index, row] of rows.entries()) {
      if (row.lookahead) break
      if (index % ROWS_PER_READ === 0) {
        await versions.flush()
        const next = rows.slice(index, index + ROWS_PER_READ)
        const holdsInsert = next.some(({ operation }) => operation === 'INSERT')
        const firstHlc = next.reduce((first, { hlc }) => (hlc < first ? hlc : first), row.hlc)
        await versions.prepare(writtenRows(next), holdsInsert ? null : firstHlc)
      }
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
        await versions.recordDeletes(deletes)
        deletes = []
      }

      const { table_name: tableName, hlc, node_id: nodeId } = row
      const rowId = String(row.row_id)
      const version = { hlc, nodeId }
      const images = decodeImages(row)
      if (images === null) {
        const every = await ordinaryColumnNames(tx, tableName)
        await versions.recordWrite({ tableName, rowId, written: every, tableColumns: every, version }, 'newer')
        continue
      }
      const { oldData, newData } = images
      const tableColumns = Object.keys(newData)
      let written = tableColumns

      if (row.operation !== 'INSERT') {
        const key = await declaredKey(tx, tableName, keys)
        const oldId = await previousRowId(tx, key, tableName, oldData, newData, rowId, row.old_data)
        if (oldId !== rowId) await versions.replaceOlderWithDelete({ tableName, rowId: oldId }, version)
        else {
          written = tableColumns.filter(column => !sameValue(newData[column], oldData[column]))
        }
      }

      await versions.recordWrite({ tableName, rowId, written, tableColumns, version }, 'newer')
    }
    await versions.recordDeletes(deletes)
    await versions.flush()
    if (!bounded || passedEnd || (!rows.at(-1)?.lookahead && rows.length < limit)) break
  }
}

function decodeImages(row: ChangeRow): Record<'oldData' | 'newData', Record<string, unknown>> | null {
  try {
    return {
      oldData: row.old_data ? decodeLoggedRow(row.old_data, row) : {},
      newData: row.new_data ? decodeLoggedRow(row.new_data, row) : {},
    }
  } catch (error) {
    if (error instanceof UnreadableChangeError) return null
    throw error
  }
}

async function ordinaryColumnNames(tx: SQLiteConnection, table: string): Promise<string[]> {
  const columns = await tableColumnsWithGenerated(tx, table)
  return columns.filter(({ hidden }) => hidden === TABLE_XINFO_HIDDEN.ordinary).map(({ name }) => name)
}

function sameValue(a: unknown, b: unknown): boolean {
  if (a === b) return true
  if (typeof a === 'string' && typeof b === 'string') return false
  return canonicaliseForChecksum(a) === canonicaliseForChecksum(b)
}

function* writtenRows(rows: readonly (ChangeRow & { lookahead?: number | bigint })[]): Iterable<VersionedRow> {
  for (const { operation, table_name: tableName, row_id: rowId, lookahead } of rows) {
    if (
      lookahead ||
      operation === 'DELETE' ||
      operation === 'DDL' ||
      operation === 'MIGRATION' ||
      operation === 'EXPIRY'
    )
      continue
    yield { tableName, rowId: String(rowId) }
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
