import { createHash, type Hash } from 'node:crypto'
import { BATCH_ENVELOPE_BYTES, BATCH_TARGET_BYTES } from '../../core/sync/change-bytes.js'
import { BatchValidationError } from '../../replication/errors.js'
import type { PagePart } from './generated/replication.js'

export type PageHeader = Omit<PagePart, 'data' | 'checksum' | 'partIndex' | 'last'>

const MAX_SQLITE_PAGES = 4_294_967_294
const LOCK_BYTE = 0x40000000
const MAX_INT64 = 0x7fff_ffff_ffff_ffffn
const COMMIT_ID = /^[0-9a-f]{32}$/
const EMPTY = Buffer.alloc(0)

function checkHeader(header: PageHeader): void {
  const { groupId, primaryTerm, commitId, previousId, sequence, pageSize, databasePages, requestId } = header
  if (
    !groupId ||
    primaryTerm < 1n ||
    primaryTerm > MAX_INT64 ||
    !COMMIT_ID.test(commitId) ||
    (requestId ? previousId !== '' : !COMMIT_ID.test(previousId) || previousId === commitId) ||
    sequence < 0n ||
    sequence > MAX_INT64 ||
    !Number.isInteger(pageSize) ||
    pageSize < 512 ||
    pageSize > 65_536 ||
    (pageSize & (pageSize - 1)) !== 0 ||
    !Number.isInteger(databasePages) ||
    databasePages < 1 ||
    databasePages > MAX_SQLITE_PAGES
  )
    throw new BatchValidationError('Invalid page transfer header')
}

function sameHeader(a: PageHeader, b: PageHeader): boolean {
  return (
    a.groupId === b.groupId &&
    a.primaryTerm === b.primaryTerm &&
    a.commitId === b.commitId &&
    a.previousId === b.previousId &&
    a.sequence === b.sequence &&
    a.pageSize === b.pageSize &&
    a.databasePages === b.databasePages &&
    a.requestId === b.requestId
  )
}

function prefix(header: PageHeader): Buffer {
  const { groupId, primaryTerm, commitId, previousId, sequence, pageSize, databasePages, requestId } = header
  const strings = [groupId, commitId, previousId, requestId]
  const bytes = Buffer.allocUnsafe(24 + strings.reduce((size, value) => size + 4 + Buffer.byteLength(value), 0))
  let offset = 0
  function string(value: string) {
    offset = bytes.writeUInt32BE(Buffer.byteLength(value), offset)
    offset += bytes.write(value, offset)
  }
  string(groupId)
  offset = bytes.writeBigInt64BE(primaryTerm, offset)
  string(commitId)
  string(previousId)
  offset = bytes.writeBigInt64BE(sequence, offset)
  offset = bytes.writeUInt32BE(pageSize, offset)
  offset = bytes.writeUInt32BE(databasePages, offset)
  string(requestId)
  return bytes
}

export class PageEncoder {
  private readonly hash: Hash
  private index = 0n
  private readonly capacity: number
  private ended = false

  constructor(
    private readonly header: PageHeader,
    limit: number,
  ) {
    checkHeader(header)
    const bytes = prefix(header)
    this.hash = createHash('sha256').update(bytes)
    this.capacity = Math.min(BATCH_TARGET_BYTES, limit + BATCH_ENVELOPE_BYTES - bytes.length - 128)
    if (this.capacity < 1) throw new BatchValidationError('The page header exceeds the group message limit')
  }

  *parts(chunk: Uint8Array, final: boolean): Generator<PagePart> {
    if (this.ended || !chunk.length) throw new BatchValidationError('Unexpected page data')
    const bytes = Buffer.from(chunk.buffer, chunk.byteOffset, chunk.length)
    for (let offset = 0; offset < bytes.length; offset += this.capacity) {
      const data = bytes.subarray(offset, offset + this.capacity)
      this.hash.update(data)
      const last = final && offset + data.length === bytes.length
      this.ended = last
      yield {
        ...this.header,
        partIndex: this.index++,
        last,
        data,
        checksum: last ? this.hash.digest() : EMPTY,
      }
    }
  }
}

export class PageDecoder {
  private readonly hash: Hash
  private digest?: string
  private next = 0n
  private readonly lockPage: number
  private readonly number = Buffer.allocUnsafe(4)
  private offset = 0
  private previous = 0
  private ended = false

  constructor(readonly header: PageHeader) {
    checkHeader(header)
    this.hash = createHash('sha256').update(prefix(header))
    this.lockPage = LOCK_BYTE / header.pageSize + 1
  }

  verifiedChecksum() {
    if (!this.digest) throw new BatchValidationError('The snapshot checksum is missing')
    return { hash: this.digest, prefix: prefix(this.header) }
  }

  accept(part: PagePart, unpack = false): Uint8Array {
    if (
      this.ended ||
      part.partIndex !== this.next ||
      !sameHeader(this.header, part) ||
      !part.data.length ||
      part.checksum.length !== (part.last ? 32 : 0)
    )
      throw new BatchValidationError('The page transfer changed or skipped a part')
    this.next++
    this.hash.update(part.data)
    const width = part.pageSize + 4
    const aligned = !this.offset && part.data.length % width === 0
    const beforeLock = this.previous + part.data.length / width + 1 < this.lockPage
    const reuse = unpack && aligned && (beforeLock || this.previous > this.lockPage)
    const pages = reuse ? new DataView(part.data.buffer, part.data.byteOffset, part.data.length) : undefined
    const database = unpack ? (reuse ? part.data : Buffer.alloc(part.data.length + part.pageSize)) : undefined
    let written = 0
    for (let pos = 0; pos < part.data.length; ) {
      if (pages) {
        const page = pages.getUint32(pos)
        if (page !== this.previous + 1 || page > part.databasePages)
          throw new BatchValidationError('Invalid page number in transfer')
        this.previous = page
        part.data.copyWithin(written, pos + 4, pos + width)
        written += part.pageSize
        pos += width
        continue
      }
      if (this.offset < 4) {
        const count = Math.min(4 - this.offset, part.data.length - pos)
        this.number.set(part.data.subarray(pos, pos + count), this.offset)
        this.offset += count
        pos += count
        if (this.offset < 4) break
        const page = this.number.readUInt32BE()
        let expected = this.previous + 1
        if (expected === this.lockPage) {
          expected++
          written += part.pageSize
        }
        if (
          page < expected ||
          page > part.databasePages ||
          page === this.lockPage ||
          (part.requestId && page !== expected)
        )
          throw new BatchValidationError('Invalid page number in transfer')
        this.previous = page
      }
      const count = Math.min(width - this.offset, part.data.length - pos)
      if (database) {
        database.set(part.data.subarray(pos, pos + count), written)
        written += count
      }
      this.offset += count
      pos += count
      if (this.offset === width) this.offset = 0
    }
    if (!part.last) return database?.subarray(0, written) ?? part.data
    this.ended = true
    const end = part.databasePages === this.lockPage ? this.lockPage - 1 : part.databasePages
    const digest = this.hash.digest()
    if (this.offset || !this.previous || (part.requestId && this.previous !== end) || !digest.equals(part.checksum))
      throw new BatchValidationError('The page transfer is incomplete or its checksum is invalid')
    if (unpack) this.digest = digest.toString('hex')
    if (part.databasePages === this.lockPage) written += part.pageSize
    return database?.subarray(0, written) ?? part.data
  }
}
