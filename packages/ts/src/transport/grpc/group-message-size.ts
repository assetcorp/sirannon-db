import { BinaryWriter, WireType } from '@bufbuild/protobuf/wire'
import { makeGenericClientConstructor } from '@grpc/grpc-js'
import { BATCH_ENVELOPE_BYTES, changeBytes, checkChangeBytes } from '../../core/sync/change-bytes.js'
import { ReplicationError } from '../../replication/errors.js'
import { fromProtoChange } from './codec.js'
import {
  PagePart,
  type ReplicationClient,
  ReplicationMessage,
  ReplicationService,
  SyncMessage,
} from './generated/replication.js'

const sizes = new WeakMap<ReplicationMessage | SyncMessage, number>()
const encoded = new WeakMap<ReplicationMessage, Buffer>()
const commits = new WeakMap<PagePart, Buffer>()
const PAGE_PART_FIELD = 6
const PAGE_DATA_FIELD = 11
const EMPTY = Buffer.alloc(0)

/**
 * Reserves space before the pages for the group ID and the remaining fields of a single commit.
 * @param group - The replication group ID.
 * @returns The maximum header length in bytes.
 * @internal
 */
export function pagePrefixBytes(group: string): number {
  return 152 + Buffer.byteLength(group)
}

function pageHeader(part: PagePart) {
  const { data } = part
  const fields = PagePart.encode({ ...part, data: EMPTY })
    .tag(PAGE_DATA_FIELD, WireType.LengthDelimited)
    .uint32(data.length)
    .finish()
  return new BinaryWriter()
    .tag(PAGE_PART_FIELD, WireType.LengthDelimited)
    .uint32(fields.length + data.length)
    .raw(fields)
    .finish()
}

function encodeSync(message: SyncMessage): Buffer {
  const part = message.pagePart
  if (!part) return ReplicationService.sync.responseSerialize(message)
  const header = pageHeader(part)
  const bytes = Buffer.allocUnsafe(header.length + part.data.length)
  bytes.set(header)
  bytes.set(part.data, header.length)
  return bytes
}

/**
 * Writes the protobuf header into the space that the writer reserved before a complete commit.
 * @param part - The single part that every replica receives for this commit.
 * @internal
 */
export function framePageCommit(part: PagePart): void {
  const { data } = part
  if (data.byteOffset !== pagePrefixBytes(part.groupId) || data.byteOffset + data.length !== data.buffer.byteLength)
    return
  const header = pageHeader(part)
  if (header.length > data.byteOffset) return
  const bytes = Buffer.from(data.buffer, data.byteOffset - header.length, header.length + data.length)
  bytes.set(header)
  commits.set(part, bytes)
}

function encode(message: ReplicationMessage): Buffer {
  const commit = message.pagePart && commits.get(message.pagePart)
  if (commit) return commit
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
  if (message.batch || message.pagePart || message.compactPart || message.compactCommit)
    sizes.set(message, bytes.length)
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
    sync: {
      ...ReplicationService.sync,
      requestDeserialize: decodeSync,
      responseDeserialize: decodeSync,
      responseSerialize: encodeSync,
    },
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
