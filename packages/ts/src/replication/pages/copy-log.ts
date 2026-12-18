import { createHash, randomUUID } from 'node:crypto'
import { type FileHandle, open, unlink } from 'node:fs/promises'
import type { PageImage, PagePosition } from '../../core/driver/pages.js'
import { DEFAULT_MAX_CHANGE_BYTES } from '../../core/sync/change-bytes.js'
import type { PagePart } from '../../transport/grpc/generated/replication.js'
import type { GroupTransport } from '../../transport/grpc/group-transport.js'
import { PageEncoder } from '../../transport/grpc/page-transfer.js'
import { ReplicationError } from '../errors.js'

export interface Point extends PagePosition {
  order: number
  time: number
}

export interface Follower {
  opening: string
  credited?: Point
  offered: Point
  snapshot: boolean
  sending: boolean
  pending: Point[]
  progress: number
}

export interface Commit extends Point {
  previousId: string
  image: PageImage
  part?: PagePart
  compact?: boolean
}

/**
 * Frames one commit for every replica that follows the same history.
 * @param next - The commit after the replica's last position.
 * @param transport - The group's shared stream.
 * @param term - The term that authorised the transfer.
 * @returns The parts in transmission order.
 * @internal
 */
export function commitParts(next: Commit, transport: GroupTransport, term: bigint) {
  if (next.part?.primaryTerm === term) return [next.part]
  const { pageSize, databasePages, data } = next.image
  const header = {
    pageSize,
    databasePages,
    groupId: transport.group,
    primaryTerm: term,
    sequence: next.sequence,
    commitId: next.commitId,
    previousId: next.previousId,
    requestId: '',
  }
  return new PageEncoder(header, transport.sizeLimit).parts(data, true)
}

async function temporaryFile(database: string) {
  const path = `${database}.pages-copy-${randomUUID()}`
  const file = await open(path, 'wx+', 0o600)
  try {
    await unlink(path)
    return file
  } catch (error) {
    await file.close()
    throw error
  }
}

class Segment {
  private readonly file: Promise<FileHandle>
  private written = Promise.resolve()
  private failure?: unknown
  size = 0
  pending = 0

  constructor(path: string) {
    this.file = temporaryFile(path)
  }

  private write(data: Uint8Array) {
    this.size += data.length
    this.pending += data.length
    this.written = this.written
      .then(async () => {
        if (!this.failure) await (await this.file).writeFile(data)
      })
      .catch(error => {
        this.failure = error
      })
      .finally(() => {
        this.pending -= data.length
      })
    return this.written
  }

  append(commit: Commit) {
    const { image, part: _, ...position } = commit
    const { data, ...layout } = image
    const offset = this.size
    const length = data.length
    const hash = createHash('sha256').update(data).digest()
    const written = this.write(data)
    return async () => {
      await written
      if (this.failure) throw this.failure
      const file = await this.file
      const bytes = Buffer.allocUnsafe(length)
      let n = 0
      while (n < length) {
        const { bytesRead } = await file.read(bytes, n, length - n, offset + n)
        if (!bytesRead) throw new ReplicationError('The copy log is incomplete')
        n += bytesRead
      }
      if (!hash.equals(createHash('sha256').update(bytes).digest()))
        throw new ReplicationError('The copy log has changed')
      return { ...position, image: { ...layout, data: bytes } }
    }
  }

  close() {
    void this.written.then(async () => (await this.file).close()).catch(() => undefined)
  }
}

export class CopyLog {
  readonly readers = new Map<string, Point>()
  private readonly entries = new Map<string, () => Promise<Commit>>()
  private segment?: Segment

  keep(commit: Commit, path: string, followers?: ReadonlyMap<string, Follower>) {
    if (followers) {
      for (const [id, peer] of followers) {
        const sent = peer.pending.at(-1) ?? peer.credited ?? peer.offered
        if (sent.order < commit.order && !this.readers.has(id)) this.readers.set(id, sent)
      }
    }
    if (!this.readers.size) return
    if (![...this.readers.values()].some(p => p.order < commit.order)) return
    const { pageSize, databasePages, data } = commit.image
    const budget = Math.max(DEFAULT_MAX_CHANGE_BYTES, pageSize * databasePages)
    if (
      (this.segment?.pending ?? 0) + data.length > DEFAULT_MAX_CHANGE_BYTES ||
      (this.segment?.size ?? 0) + data.length > budget
    )
      return this.clear()
    this.segment ??= new Segment(path)
    this.entries.set(commit.previousId, this.segment.append(commit))
  }

  next(peer: string, previous: string) {
    if (this.readers.has(peer)) return this.entries.get(previous)?.()
  }

  release(peer: string) {
    if (this.readers.delete(peer) && !this.readers.size) this.clear()
  }

  clear() {
    this.readers.clear()
    this.entries.clear()
    this.segment?.close()
    this.segment = undefined
  }
}
