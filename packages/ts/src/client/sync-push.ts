import { encodeTaggedValues } from '../core/cdc/encoding.js'
import type { ReplicationBatch } from '../core/sync/types.js'
import type { ChangesRequest, ChangesResponse } from '../server/sync-protocol.js'
import { postJson, type RequestIdentity } from './http-json.js'
import { RemoteError } from './types.js'

/**
 * Encodes a device-sync batch into the shape that the changes route accepts.
 *
 * @internal
 */
export function encodeSyncBatch(batch: ReplicationBatch): ChangesRequest['batch'] {
  const seqs = batch.changeSeqs
  return {
    sourceNodeId: batch.sourceNodeId,
    batchId: batch.batchId,
    fromSeq: batch.fromSeq.toString(),
    toSeq: batch.toSeq.toString(),
    hlcRange: { min: batch.hlcRange.min, max: batch.hlcRange.max },
    changes: batch.changes.map((change, index) => ({
      table: change.table,
      operation: change.operation,
      rowId: change.rowId,
      primaryKey: encodeTaggedValues(change.primaryKey) as Record<string, unknown>,
      hlc: change.hlc,
      txId: change.txId,
      nodeId: change.nodeId,
      newData: change.newData === null ? null : (encodeTaggedValues(change.newData) as Record<string, unknown>),
      oldData: change.oldData === null ? null : (encodeTaggedValues(change.oldData) as Record<string, unknown>),
      ...(seqs?.[index] === undefined ? {} : { seq: seqs[index].toString() }),
    })),
    checksum: batch.checksum,
    ...(batch.txContinues === true ? { txContinues: true } : {}),
  }
}

/**
 * Sends a device-sync batch to the server and returns how many changes the server applied, skipped, and counted as conflicts.
 *
 * @internal
 */
export async function pushSyncBatch(
  baseUrl: string,
  databaseId: string,
  batch: ReplicationBatch,
  identity?: RequestIdentity,
  timeoutMs?: number,
  schemaVersion?: number,
): Promise<ChangesResponse> {
  const url = `${baseUrl}/db/${encodeURIComponent(databaseId)}/changes`
  const body: ChangesRequest = {
    batch: encodeSyncBatch(batch),
    ...(schemaVersion !== undefined ? { schemaVersion } : {}),
  }
  const data = await postJson(url, body, identity, timeoutMs)

  const result = data as Partial<ChangesResponse>
  if (
    typeof result.applied !== 'number' ||
    typeof result.skipped !== 'number' ||
    typeof result.conflicts !== 'number'
  ) {
    throw new RemoteError('INVALID_RESPONSE', 'Changes response must carry applied, skipped, and conflicts counts')
  }
  return { applied: result.applied, skipped: result.skipped, conflicts: result.conflicts }
}
