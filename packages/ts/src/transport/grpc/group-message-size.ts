import { makeGenericClientConstructor } from '@grpc/grpc-js'
import { BATCH_ENVELOPE_BYTES, changeBytes, checkChangeBytes } from '../../core/sync/change-bytes.js'
import { ReplicationError } from '../../replication/errors.js'
import { fromProtoChange } from './codec.js'
import { type ReplicationClient, ReplicationMessage, ReplicationService, SyncMessage } from './generated/replication.js'

const sizes = new WeakMap<ReplicationMessage | SyncMessage, number>()
const encoded = new WeakMap<ReplicationMessage, Buffer>()

function encode(message: ReplicationMessage): Buffer {
  const cached = encoded.get(message)
  if (cached) {
    encoded.delete(message)
    return cached
  }
  const bytes = ReplicationMessage.encode(message).finish()
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)
}

/**
 * Keeps a queued message's encoded bytes for the gRPC serialiser.
 * @param message - The outgoing message.
 * @returns The number of bytes that the message occupies.
 * @internal
 */
export function queueMessage(message: ReplicationMessage): number {
  const bytes = encode(message)
  encoded.set(message, bytes)
  return bytes.length
}

function decode(bytes: Buffer): ReplicationMessage {
  const message = ReplicationMessage.decode(bytes)
  if (message.batch || message.pagePart) sizes.set(message, bytes.length)
  return message
}

function decodeSync(bytes: Buffer): SyncMessage {
  const message = SyncMessage.decode(bytes)
  if (message.pagePart) sizes.set(message, bytes.length)
  return message
}

/**
 * Checks the size of the complete message, including fields that the decoder skips.
 * @param message - The message from the shared stream.
 * @param limit - The group's limit for one change in bytes.
 * @internal
 */
export function checkPageSize(message: ReplicationMessage | SyncMessage, limit: number): void {
  const bytes = sizes.get(message)
  if (bytes === undefined || bytes > limit + BATCH_ENVELOPE_BYTES)
    throw new ReplicationError('The page transfer exceeds the group message limit')
}

export function groupService() {
  const service = {
    ...ReplicationService,
    sync: { ...ReplicationService.sync, requestDeserialize: decodeSync, responseDeserialize: decodeSync },
    replicate: {
      ...ReplicationService.replicate,
      requestDeserialize: decode,
      responseDeserialize: decode,
      requestSerialize: encode,
      responseSerialize: encode,
    },
  }
  const Client = makeGenericClientConstructor(
    service,
    'sirannon.replication.v1.Replication',
  ) as unknown as typeof ReplicationClient
  return { service, Client }
}

export function checkGroupBatchSize(message: ReplicationMessage, limit: number): void {
  const bytes = sizes.get(message)
  if (bytes !== undefined && bytes <= limit) return
  if (bytes !== undefined && bytes > limit + BATCH_ENVELOPE_BYTES)
    throw new ReplicationError('The batch exceeds the group message limit')
  for (const row of message.batch?.changes ?? []) checkChangeBytes(changeBytes(fromProtoChange(row)), limit, row.table)
}
