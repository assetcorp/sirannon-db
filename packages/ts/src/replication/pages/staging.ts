import { createHash, randomUUID } from 'node:crypto'
import { type FileHandle, open, readdir, readFile, rename, rm, stat } from 'node:fs/promises'
import { basename, dirname, join } from 'node:path'
import * as v from 'valibot'
import { type PageLayout, type PagePosition, replicationPages } from '../../core/driver/pages.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { BATCH_TARGET_BYTES } from '../../core/sync/change-bytes.js'
import { selectMaxAssignedChangeSeq } from '../../core/system-catalog/changes-table.js'
import { selectPageCommit } from '../../core/system-catalog/page-commits-table.js'
import type { PagePart } from '../../transport/grpc/generated/replication.js'
import { PageDecoder, type PageHeader } from '../../transport/grpc/page-transfer.js'
import { ReplicationError } from '../errors.js'

export interface StagedImage extends PagePosition, PageLayout {
  data: { path: string; hash: string }
}

const manifest = v.object({
  commitId: v.pipe(v.string(), v.regex(/^[a-f0-9]{32}$/)),
  sequence: v.pipe(v.string(), v.regex(/^\d+$/)),
  hash: v.pipe(v.string(), v.regex(/^[a-f0-9]{64}$/)),
  pageSize: v.pipe(v.number(), v.integer(), v.minValue(512), v.maxValue(65536)),
  databasePages: v.pipe(v.number(), v.integer(), v.minValue(1), v.maxValue(4294967294)),
})

/**
 * Flushes the directory after a snapshot replaces the database.
 * @param path - The database or its installation record.
 * @internal
 */
export async function syncDirectory(path: string) {
  if (process.platform === 'win32') return
  const directory = await open(dirname(path), 'r')
  try {
    await directory.sync()
  } finally {
    await directory.close()
  }
}

const receipt = v.object({
  identity: v.string(),
  node: v.string(),
  group: v.string(),
  request: v.pipe(v.string(), v.minLength(1)),
  commitId: v.pipe(v.string(), v.regex(/^[a-f0-9]{32}$/)),
})

async function identity(path: string) {
  const file = await stat(path, { bigint: true })
  return [file.dev, file.ino, file.birthtimeNs].join('/')
}

export class Installation {
  constructor(
    private readonly db: string,
    private readonly node: string,
    private readonly group: string,
  ) {}

  async recover(conn: SQLiteConnection) {
    const raw = await readFile(`${this.db}.pages-local`, 'utf8').catch(error => {
      if (error.code === 'ENOENT') return null
      throw error
    })
    if (!raw) return null
    const saved = v.parse(receipt, JSON.parse(raw))
    if (saved.node !== this.node || saved.group !== this.group || saved.identity !== (await identity(this.db)))
      return null
    return (await selectPageCommit(conn, saved.commitId)) ? saved.request : null
  }

  async invalidate() {
    const path = `${this.db}.pages-local`
    await rm(path, { force: true })
    await syncDirectory(path)
  }

  async record(request: string, commitId: string) {
    const path = `${this.db}.pages-local`
    const temp = `${path}.${randomUUID()}`
    const file = await open(temp, 'wx', 0o600)
    try {
      const row = { node: this.node, group: this.group, identity: await identity(this.db), request, commitId }
      await file.writeFile(JSON.stringify(row))
      await file.sync()
      await file.close()
      await rename(temp, path)
      await syncDirectory(path)
    } finally {
      await file.close()
      await rm(temp, { force: true })
    }
  }
}

type Snapshot = PageLayout & PagePosition

/**
 * Reads one committed image in page order while the caller holds a read transaction.
 * @param tx - The connection that pins the snapshot.
 * @param consume - Receives each part before the reader fetches the next one.
 * @param originalId - Identifies the local copy that a replica keeps before it replaces its database.
 * @returns The layout and position of the snapshot.
 * @internal
 */
export async function readSnapshot(
  tx: SQLiteConnection,
  consume: (snapshot: Snapshot, data: Uint8Array, last: boolean) => Promise<void>,
  originalId?: string,
): Promise<Snapshot> {
  const sequence = await selectMaxAssignedChangeSeq(tx)
  const position = originalId ? { commitId: originalId, sequence } : await selectPageCommit(tx)
  if (!position || position.sequence !== sequence)
    throw new ReplicationError('The database lacks a matching page commit')
  let first = 1
  for (;;) {
    const { pageSize, databasePages, data } = await replicationPages(tx, { kind: 'snapshot', first })
    const snapshot = { ...position, pageSize, databasePages }
    first = new DataView(data.buffer, data.byteOffset, data.length).getUint32(data.length - pageSize - 4) + 1
    if (first === 0x40000000 / pageSize + 1) first++
    const last = first > databasePages
    await consume(snapshot, data, last)
    if (last) return snapshot
  }
}

export class PageFile {
  private file?: FileHandle
  private readonly hash = createHash('sha256')
  readonly path: string
  private readonly temp: string

  constructor(
    db: string,
    id: string = randomUUID(),
    private readonly database = false,
  ) {
    this.path = database ? `${db}.pages-incoming-${id}` : `${db}.pages-${id}`
    this.temp = database ? `${this.path}.part` : `${this.path}.${randomUUID()}`
  }

  static async discardInterruptedCopies(db: string, active: () => boolean) {
    const prefix = `${basename(db)}.pages-incoming-`
    const incoming = /^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}(?:\.part|-wal|-shm)?$/
    for (const file of await readdir(dirname(db))) {
      if (!active()) return
      if (file.startsWith(prefix) && incoming.test(file.slice(prefix.length)))
        await rm(join(dirname(db), file), { force: true })
    }
  }

  async write(data: Uint8Array, numbered = data) {
    this.file ??= await open(this.temp, 'wx', 0o600)
    await this.file.writeFile(data)
    this.hash.update(numbered)
  }

  async finish(layout: PageLayout & PagePosition, durable: boolean): Promise<StagedImage> {
    if (!this.file) throw new ReplicationError('The page transfer was empty')
    const { commitId, sequence, databasePages, pageSize } = layout
    const hash = this.hash.digest('hex')
    if (durable || this.database) await this.file.sync()
    await this.file.close()
    await rename(this.temp, this.path)
    if (durable) {
      const file = await open(this.temp, 'wx', 0o600)
      try {
        await file.writeFile(JSON.stringify({ commitId, sequence: String(sequence), databasePages, pageSize, hash }))
        await file.sync()
      } finally {
        await file.close()
      }
      await rename(this.temp, `${this.path}.json`)
      await syncDirectory(this.path)
    }
    return { commitId, sequence, databasePages, pageSize, data: { hash, path: this.path } }
  }

  async recover(): Promise<StagedImage | null> {
    const raw = await readFile(`${this.path}.json`, 'utf8').catch(error => {
      if (error.code === 'ENOENT') return null
      throw error
    })
    if (raw === null) return null
    const { hash, sequence, ...layout } = v.parse(manifest, JSON.parse(raw))
    return { ...layout, sequence: BigInt(sequence), data: { path: this.path, hash } }
  }

  async discard() {
    await this.file?.close()
    await rm(this.temp, { force: true })
  }

  async remove() {
    await this.discard()
    if (this.database) {
      await rm(`${this.path}-shm`, { force: true })
      await rm(`${this.path}-wal`, { force: true })
    } else await rm(`${this.path}.json`, { force: true })
    await rm(this.path, { force: true })
  }

  async snapshot(conn: SQLiteConnection, durable: boolean, originalId?: string): Promise<StagedImage> {
    try {
      const snapshot = await conn.transaction(tx => readSnapshot(tx, (_, data) => this.write(data), originalId))
      return await this.finish(snapshot, durable)
    } finally {
      await this.discard()
    }
  }

  async *chunks(image: StagedImage) {
    const file = await open(this.path, 'r')
    const hash = createHash('sha256')
    try {
      let remaining = (await file.stat()).size
      while (remaining > 0) {
        const data = Buffer.alloc(Math.min(BATCH_TARGET_BYTES, remaining))
        const { bytesRead } = await file.read(data)
        if (!bytesRead) throw new ReplicationError('The page file is incomplete')
        remaining -= bytesRead
        const chunk = data.subarray(0, bytesRead)
        hash.update(chunk)
        if (!remaining && hash.digest('hex') !== image.data.hash) throw new ReplicationError('The snapshot changed')
        yield { chunk, last: !remaining }
      }
    } finally {
      await file.close()
    }
  }
}

export class IncomingPages {
  readonly decoder: PageDecoder
  readonly file: PageFile
  private tail = Promise.resolve()
  private finished = false
  private readonly database: boolean

  constructor(db: string, header: PageHeader, durable = false) {
    this.decoder = new PageDecoder(header)
    this.database = !!header.requestId && !durable
    this.file = new PageFile(db, durable ? header.commitId : undefined, this.database)
  }

  accept(part: PagePart) {
    const data = this.decoder.accept(part, this.database)
    this.finished = part.last
    this.tail = this.tail.then(() => this.file.write(data, part.data))
    return this.tail
  }

  async finish(durable: boolean) {
    if (!this.finished) throw new ReplicationError('The peer ended a partial transfer')
    await this.tail
    return this.file.finish(this.decoder.header, durable)
  }

  async cancel() {
    await this.tail.catch(() => undefined)
    await this.file.discard()
  }
}
