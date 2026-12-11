import { decodeTaggedValues } from '../cdc/encoding.js'
import type { ChangeRow } from './internal-types.js'
import type { PkResolver } from './pk.js'
import type { ReplicationChange } from './types.js'

export async function loggedChange(
  row: ChangeRow,
  pkResolver: PkResolver,
  keys?: Map<string, string[]>,
): Promise<ReplicationChange> {
  const operation = row.operation.toLowerCase() as ReplicationChange['operation']
  const isDdl = operation === 'ddl'
  const rawNewData = row.new_data ? (decodeTaggedValues(JSON.parse(row.new_data)) as Record<string, unknown>) : null
  const rawOldData = row.old_data ? (decodeTaggedValues(JSON.parse(row.old_data)) as Record<string, unknown>) : null

  let ddlStatement: string | undefined
  let newData: Record<string, unknown> | null = rawNewData
  let oldData: Record<string, unknown> | null = rawOldData
  if (isDdl) {
    const candidate = rawNewData?.ddlStatement
    if (typeof candidate === 'string') {
      ddlStatement = candidate
    }
    newData = null
    oldData = null
  }

  const metadata = isDdl || operation === 'migration' || operation === 'expiry'
  const pkColumns = metadata ? [] : await pkResolver.forTable(row.table_name, keys)

  const primaryKey: Record<string, unknown> = {}
  if (!metadata) {
    const sourceData = rawNewData ?? rawOldData ?? {}
    for (const col of pkColumns) {
      if (col in sourceData) {
        primaryKey[col] = sourceData[col]
      }
    }
  }

  const change: ReplicationChange = {
    table: row.table_name,
    operation,
    rowId: String(row.row_id),
    primaryKey,
    hlc: row.hlc,
    txId: row.tx_id,
    nodeId: row.node_id,
    newData,
    oldData,
  }
  if (ddlStatement !== undefined) {
    change.ddlStatement = ddlStatement
  }
  return change
}
