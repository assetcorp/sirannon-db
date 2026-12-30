import type { WriteConcern } from '../../core/query-types.js'
import { TransportError } from '../../replication/errors.js'
import type {
  ReplicationChange as AppReplicationChange,
  ForwardedTransaction,
  ReplicationAck,
  ReplicationBatch,
  SyncAck,
  SyncBatch,
  SyncComplete,
  SyncRequest,
  SyncTableManifest,
} from '../../replication/types.js'
import type {
  AckPayload,
  BatchPayload,
  ColumnValue,
  ForwardRequest as ProtoForwardRequest,
  ReplicationChange as ProtoReplicationChange,
  SyncTableManifest as ProtoSyncTableManifest,
  RowData,
  Statement,
  SyncAckPayload,
  SyncBatchPayload,
  SyncCompletePayload,
  SyncRequestPayload,
} from './generated/replication.js'
import { fromStorageRoot, toPieceIndex, toStorageRoot } from './storage-root-codec.js'

const PROTO_UINT32_MAX = 4_294_967_295

/**
 * Encodes one SQLite value into the gRPC column representation.
 *
 * @internal
 */
export function toColumnValue(value: unknown): ColumnValue {
  if (value === null || value === undefined) {
    return { nullValue: true }
  }
  if (typeof value === 'string') {
    return { stringValue: value }
  }
  if (typeof value === 'bigint') {
    return { intValue: value }
  }
  if (typeof value === 'number') {
    if (Number.isSafeInteger(value)) {
      return { intValue: BigInt(value) }
    }
    return { floatValue: value }
  }
  if (typeof value === 'boolean') {
    return { boolValue: value }
  }
  if (value instanceof Uint8Array || Buffer.isBuffer(value)) {
    return { blobValue: Buffer.from(value) }
  }
  throw new TypeError(
    `Unsupported value type for ColumnValue conversion: ${typeof value} (${Object.prototype.toString.call(value)})`,
  )
}

/**
 * Decodes one gRPC column value back into a SQLite value.
 *
 * @internal
 */
export function fromColumnValue(cv: ColumnValue): unknown {
  if (cv.nullValue !== undefined) return null
  if (cv.stringValue !== undefined) return cv.stringValue
  if (cv.intValue !== undefined) return cv.intValue
  if (cv.floatValue !== undefined) return cv.floatValue
  if (cv.blobValue !== undefined) return cv.blobValue
  if (cv.boolValue !== undefined) return cv.boolValue
  return null
}

export function toRowData(record: Record<string, unknown> | null): RowData | undefined {
  if (record === null || record === undefined) return undefined
  const fields: Record<string, ColumnValue> = {}
  for (const [key, value] of Object.entries(record)) {
    fields[key] = toColumnValue(value)
  }
  return { fields }
}

export function fromRowData(rowData: RowData | undefined): Record<string, unknown> | null {
  if (rowData === undefined) return null
  const result: Record<string, unknown> = {}
  for (const [key, cv] of Object.entries(rowData.fields)) {
    result[key] = fromColumnValue(cv)
  }
  return result
}

export function toProtoChange(change: AppReplicationChange): ProtoReplicationChange {
  return {
    table: change.table,
    operation: change.operation,
    rowId: change.rowId,
    primaryKey: toRowData(change.primaryKey as Record<string, unknown>),
    hlc: change.hlc,
    txId: change.txId,
    nodeId: change.nodeId,
    newData: toRowData(change.newData),
    oldData: toRowData(change.oldData),
    ddlStatement: change.ddlStatement ?? '',
  }
}

export function fromProtoChange(proto: ProtoReplicationChange): AppReplicationChange {
  return {
    table: proto.table,
    operation: proto.operation as AppReplicationChange['operation'],
    rowId: proto.rowId,
    primaryKey: (fromRowData(proto.primaryKey) ?? {}) as Record<string, unknown>,
    hlc: proto.hlc,
    txId: proto.txId,
    nodeId: proto.nodeId,
    newData: fromRowData(proto.newData),
    oldData: fromRowData(proto.oldData),
    ddlStatement: proto.ddlStatement || undefined,
  }
}

export function toBatchPayload(batch: ReplicationBatch): BatchPayload {
  return {
    sourceNodeId: batch.sourceNodeId,
    batchId: batch.batchId,
    fromSeq: batch.fromSeq,
    toSeq: batch.toSeq,
    hlcRange: { min: batch.hlcRange.min, max: batch.hlcRange.max },
    changes: batch.changes.map(toProtoChange),
    checksum: batch.checksum,
    groupId: batch.groupId ?? '',
    primaryTerm: batch.primaryTerm ?? 0n,
    afterSeq: batch.afterSeq ?? 0n,
    changeSeqs: batch.changeSeqs ?? [],
    txContinues: batch.txContinues,
  }
}

export function fromBatchPayload(payload: BatchPayload): ReplicationBatch {
  return {
    sourceNodeId: payload.sourceNodeId,
    batchId: payload.batchId,
    fromSeq: payload.fromSeq,
    toSeq: payload.toSeq,
    hlcRange: {
      min: payload.hlcRange?.min ?? '',
      max: payload.hlcRange?.max ?? '',
    },
    changes: payload.changes.map(fromProtoChange),
    ...(payload.changeSeqs?.length ? { changeSeqs: payload.changeSeqs } : {}),
    ...(payload.txContinues ? { txContinues: true } : {}),
    checksum: payload.checksum,
    groupId: payload.groupId || undefined,
    primaryTerm: payload.primaryTerm === 0n ? undefined : payload.primaryTerm,
    afterSeq: payload.afterSeq === 0n ? undefined : payload.afterSeq,
  }
}

export function toAckPayload(ack: ReplicationAck): AckPayload {
  return {
    batchId: ack.batchId,
    ackedSeq: ack.ackedSeq,
    nodeId: ack.nodeId,
    groupId: ack.groupId ?? '',
    primaryTerm: ack.primaryTerm ?? 0n,
    copyRequestId: ack.copyRequestId ?? '',
    historyTerm: ack.historyTerm,
    commitId: ack.commitId,
    commitVersion: ack.commitVersion,
    commitStoreId: ack.commitStoreId,
    storagePiece: ack.storagePiece === undefined ? undefined : BigInt(ack.storagePiece),
  }
}

export function fromAckPayload(payload: AckPayload): ReplicationAck {
  const storagePiece = payload.storagePiece === undefined ? undefined : toPieceIndex(payload.storagePiece)
  return {
    batchId: payload.batchId,
    ackedSeq: payload.ackedSeq,
    nodeId: payload.nodeId,
    groupId: payload.groupId || undefined,
    primaryTerm: payload.primaryTerm === 0n ? undefined : payload.primaryTerm,
    copyRequestId: payload.copyRequestId || undefined,
    ...(payload.historyTerm === undefined ? {} : { historyTerm: payload.historyTerm }),
    ...(payload.commitId === undefined ? {} : { commitId: payload.commitId }),
    ...(payload.commitVersion === undefined ? {} : { commitVersion: payload.commitVersion }),
    ...(payload.commitStoreId === undefined ? {} : { commitStoreId: payload.commitStoreId }),
    ...(storagePiece === undefined ? {} : { storagePiece }),
  }
}

export function toSyncRequestPayload(req: SyncRequest): SyncRequestPayload {
  return {
    requestId: req.requestId,
    joinerNodeId: req.joinerNodeId,
    completedTables: req.completedTables,
    groupId: req.groupId ?? '',
    primaryTerm: req.primaryTerm ?? 0n,
    supportsStreamVerification: req.supportsStreamVerification === true,
    historyTail: req.historyTail ? { hlc: req.historyTail.hlc, txId: req.historyTail.txId } : undefined,
    commitId: req.commitId,
    sequence: req.sequence,
    storageName: req.storageName,
  }
}

export function fromSyncRequestPayload(p: SyncRequestPayload): SyncRequest {
  return {
    requestId: p.requestId,
    joinerNodeId: p.joinerNodeId,
    completedTables: p.completedTables,
    supportsStreamVerification: p.supportsStreamVerification === true ? true : undefined,
    groupId: p.groupId || undefined,
    primaryTerm: p.primaryTerm === 0n ? undefined : p.primaryTerm,
    historyTail: p.historyTail ? { hlc: p.historyTail.hlc, txId: p.historyTail.txId } : undefined,
    ...(p.commitId === undefined ? {} : { commitId: p.commitId }),
    ...(p.sequence === undefined ? {} : { sequence: p.sequence }),
    ...(p.storageName === undefined ? {} : { storageName: p.storageName }),
  }
}

export function toSyncBatchPayload(batch: SyncBatch): SyncBatchPayload {
  return {
    requestId: batch.requestId,
    table: batch.table,
    batchIndex: batch.batchIndex,
    rows: batch.rows.map(row => toRowData(row) ?? { fields: {} }),
    schema: batch.schema ?? [],
    checksum: batch.checksum,
    isLastBatchForTable: batch.isLastBatchForTable,
    groupId: batch.groupId ?? '',
    primaryTerm: batch.primaryTerm ?? 0n,
    totalTables: batch.totalTables ?? 0,
  }
}

export function fromSyncBatchPayload(p: SyncBatchPayload): SyncBatch {
  return {
    requestId: p.requestId,
    table: p.table,
    batchIndex: p.batchIndex,
    rows: p.rows.map(r => (fromRowData(r) ?? {}) as Record<string, unknown>),
    schema: p.schema.length > 0 ? p.schema : undefined,
    checksum: p.checksum,
    isLastBatchForTable: p.isLastBatchForTable,
    groupId: p.groupId || undefined,
    primaryTerm: p.primaryTerm === 0n ? undefined : p.primaryTerm,
    totalTables: p.totalTables === 0 ? undefined : p.totalTables,
  }
}

export function toSyncCompletePayload(complete: SyncComplete): SyncCompletePayload {
  return {
    requestId: complete.requestId,
    snapshotSeq: complete.snapshotSeq,
    manifests: complete.manifests.map(m => ({
      table: m.table,
      rowCount: m.rowCount,
      pkHash: m.pkHash ?? '',
      batchDigest: m.batchDigest ?? '',
    })),
    groupId: complete.groupId ?? '',
    primaryTerm: complete.primaryTerm ?? 0n,
    historyPoint: complete.historyPoint
      ? { hlc: complete.historyPoint.hlc, txId: complete.historyPoint.txId }
      : undefined,
    resumed: complete.resumed === true,
    commitId: complete.commitId,
    storageRoot:
      complete.storageRoot && toStorageRoot(complete.storageRoot, complete.groupId ?? '', complete.primaryTerm ?? 0n),
  }
}

export function fromSyncCompletePayload(p: SyncCompletePayload): SyncComplete {
  return {
    requestId: p.requestId,
    snapshotSeq: p.snapshotSeq,
    manifests: p.manifests.map(
      (m: ProtoSyncTableManifest): SyncTableManifest => ({
        table: m.table,
        rowCount: m.rowCount,
        pkHash: m.pkHash || undefined,
        batchDigest: m.batchDigest || undefined,
      }),
    ),
    groupId: p.groupId || undefined,
    primaryTerm: p.primaryTerm === 0n ? undefined : p.primaryTerm,
    historyPoint: p.historyPoint ? { hlc: p.historyPoint.hlc, txId: p.historyPoint.txId } : undefined,
    resumed: p.resumed === true ? true : undefined,
    ...(p.commitId === undefined ? {} : { commitId: p.commitId }),
    ...(p.storageRoot === undefined ? {} : { storageRoot: fromStorageRoot(p.storageRoot) }),
  }
}

export function toSyncAckPayload(ack: SyncAck): SyncAckPayload {
  return {
    requestId: ack.requestId,
    joinerNodeId: ack.joinerNodeId,
    table: ack.table,
    batchIndex: ack.batchIndex,
    partIndex: ack.partIndex,
    success: ack.success,
    error: ack.error ?? '',
    groupId: ack.groupId ?? '',
    primaryTerm: ack.primaryTerm ?? 0n,
  }
}

export function fromSyncAckPayload(p: SyncAckPayload): SyncAck {
  return {
    ...(p.partIndex === undefined ? {} : { partIndex: p.partIndex }),
    requestId: p.requestId,
    joinerNodeId: p.joinerNodeId,
    table: p.table,
    batchIndex: p.batchIndex,
    success: p.success,
    error: p.error || undefined,
    groupId: p.groupId || undefined,
    primaryTerm: p.primaryTerm === 0n ? undefined : p.primaryTerm,
  }
}

export function toForwardRequest(req: ForwardedTransaction): ProtoForwardRequest {
  const statements: Statement[] = req.statements.map(s => {
    const namedParams: Record<string, ColumnValue> = {}
    const positionalParams: ColumnValue[] = []
    if (s.params !== undefined && s.params !== null) {
      if (Array.isArray(s.params)) {
        for (const v of s.params) {
          positionalParams.push(toColumnValue(v))
        }
      } else {
        for (const [k, v] of Object.entries(s.params as Record<string, unknown>)) {
          namedParams[k] = toColumnValue(v)
        }
      }
    }
    return { sql: s.sql, namedParams, positionalParams }
  })
  const writeConcernTimeoutMs = req.writeConcern?.timeoutMs ?? 0
  if (writeConcernTimeoutMs > PROTO_UINT32_MAX) {
    throw new TransportError(
      `Write concern timeoutMs ${writeConcernTimeoutMs} exceeds the ${PROTO_UINT32_MAX} ms that a forwarded write can carry`,
    )
  }
  return {
    requestId: req.requestId,
    statements,
    groupId: req.groupId ?? '',
    primaryTerm: req.primaryTerm ?? 0n,
    writeConcernLevel: req.writeConcern?.level ?? '',
    writeConcernTimeoutMs,
  }
}

function fromForwardWriteConcern(proto: ProtoForwardRequest): WriteConcern | undefined {
  const level = proto.writeConcernLevel
  if (level === '') return undefined
  if (level !== 'local' && level !== 'majority' && level !== 'all') {
    throw new TransportError(`Forward request states an unknown write concern level '${level}'`)
  }
  return proto.writeConcernTimeoutMs > 0 ? { level, timeoutMs: proto.writeConcernTimeoutMs } : { level }
}

export function fromForwardRequest(proto: ProtoForwardRequest): ForwardedTransaction {
  const statements = proto.statements.map(s => {
    const hasNamed = Object.keys(s.namedParams).length > 0
    const hasPositional = s.positionalParams.length > 0
    let params: Record<string, unknown> | unknown[] | undefined
    if (hasNamed) {
      const named: Record<string, unknown> = {}
      for (const [k, cv] of Object.entries(s.namedParams)) {
        named[k] = fromColumnValue(cv)
      }
      params = named
    } else if (hasPositional) {
      params = s.positionalParams.map(fromColumnValue)
    }
    return { sql: s.sql, params }
  })
  const writeConcern = fromForwardWriteConcern(proto)
  return {
    requestId: proto.requestId,
    statements,
    groupId: proto.groupId || undefined,
    primaryTerm: proto.primaryTerm === 0n ? undefined : proto.primaryTerm,
    ...(writeConcern === undefined ? {} : { writeConcern }),
  }
}
