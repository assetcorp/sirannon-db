import { makeGenericClientConstructor } from '@grpc/grpc-js'
import { BATCH_ENVELOPE_BYTES, changeBytes, checkChangeBytes } from '../../core/sync/change-bytes.js'
import { ReplicationError } from '../../replication/errors.js'
import { fromProtoChange } from './codec.js'
import { type ReplicationClient, ReplicationMessage, ReplicationService } from './generated/replication.js'

const sizes = new WeakMap<ReplicationMessage, number>()
function decode(bytes: Buffer): ReplicationMessage {
  const message = ReplicationMessage.decode(bytes)
  if (message.batch) sizes.set(message, bytes.length)
  return message
}

/**
 * Creates the replication service and client that retain the byte length of incoming batches.
 * @returns The gRPC service and client constructor for a shared node.
 * @internal
 */
export function groupService() {
  const service = {
    ...ReplicationService,
    replicate: { ...ReplicationService.replicate, requestDeserialize: decode, responseDeserialize: decode },
  }
  const Client = makeGenericClientConstructor(
    service,
    'sirannon.replication.v1.Replication',
  ) as unknown as typeof ReplicationClient
  return { service, Client }
}

/**
 * Checks the receiving group's message and change limits before decoding SQLite values for the engine.
 * @param message - The received message.
 * @param limit - The group's largest encoded change.
 * @throws ReplicationError when a change or the batch exceeds its limit.
 * @internal
 */
export function checkGroupBatchSize(message: ReplicationMessage, limit: number): void {
  const bytes = sizes.get(message)
  if (bytes !== undefined && bytes <= limit) return
  if (bytes !== undefined && bytes > limit + BATCH_ENVELOPE_BYTES)
    throw new ReplicationError('The batch exceeds the group message limit')
  for (const row of message.batch?.changes ?? []) checkChangeBytes(changeBytes(fromProtoChange(row)), limit, row.table)
}
