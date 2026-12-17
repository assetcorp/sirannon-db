import { createHash } from 'node:crypto'
import { open } from 'node:fs/promises'
import type { Database } from 'better-sqlite3'
import {
  bindPages,
  type PageImage,
  type PageLayout,
  type PageProgress,
  type PageRequest,
} from '../../core/driver/pages.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { SirannonError } from '../../core/errors.js'
import { BATCH_TARGET_BYTES } from '../../core/sync/change-bytes.js'
import { selectMaxAssignedChangeSeq } from '../../core/system-catalog/changes-table.js'
import { selectPageCommit } from '../../core/system-catalog/page-commits-table.js'

const INFO = 0
const FRAMES = 1
const READ = 2
const VERIFY = 3
const WRITE = 4
const FINISH = 5
const REPLACE = 6
const LOCK_BYTE = 0x40000000
const EMPTY = Buffer.alloc(0)

type NativePages = (op: number, data: Buffer, pages: number) => void

function fail(message: string): never {
  throw new SirannonError(message, 'REPLICATION_ERROR')
}

function pageInfo(call: NativePages) {
  const info = Buffer.alloc(16)
  call(INFO, info, 0)
  return {
    pageSize: info.readUInt32BE(0),
    databasePages: info.readUInt32BE(4),
    frameCount: info.readUInt32BE(8),
    serial: info.readUInt32BE(12),
  }
}

function readPages(call: NativePages, info: ReturnType<typeof pageInfo>, first?: number, prefixBytes = 0): Buffer {
  const { pageSize, databasePages, frameCount } = info
  const width = pageSize + 4
  const lock = LOCK_BYTE / pageSize + 1
  let pages: number[]
  if (first === undefined) {
    if (!frameCount) fail('SQLite no longer holds the last commit')
    const frames = Buffer.alloc(frameCount * 4)
    call(FRAMES, frames, databasePages)
    const changed = new Set<number>()
    for (let offset = 0; offset < frames.length; offset += 4) {
      const page = frames.readUInt32BE(offset)
      if (page <= databasePages && page !== lock) changed.add(page)
    }
    pages = [...changed].sort((a, b) => a - b)
  } else {
    pages = []
    const end = Math.min(databasePages, first + Math.floor(BATCH_TARGET_BYTES / width) - 1)
    for (let page = first; page <= end; page++) if (page !== lock) pages.push(page)
  }
  if (!pages.length) fail('SQLite returned no pages')
  const data = Buffer.alloc(prefixBytes + pages.length * width).subarray(prefixBytes)
  for (const [index, page] of pages.entries()) data.writeUInt32BE(page, index * width)
  call(READ, data, databasePages)
  return data
}

function inspect(
  call: NativePages,
  info: ReturnType<typeof pageInfo>,
  request: Extract<PageRequest, PageLayout>,
  onStep?: PageProgress,
) {
  const { databasePages, pageSize } = info
  if (request.data instanceof Uint8Array || databasePages !== request.databasePages)
    fail('The snapshot has the wrong length')
  const hash = createHash('sha256')
  if (request.data.prefix) hash.update(request.data.prefix)
  let first = 1
  while (first <= databasePages) {
    if (Atomics.load(request.cancelled, 0)) fail('The group closed during verification')
    const chunk = readPages(call, info, first)
    first = chunk.readUInt32BE(chunk.length - pageSize - 4) + 1
    if (first === LOCK_BYTE / pageSize + 1) first++
    hash.update(chunk)
    try {
      call(VERIFY, chunk, databasePages)
    } finally {
      chunk.fill(0)
    }
    onStep?.({ totalPages: databasePages, remainingPages: Math.max(0, databasePages - first + 1) })
  }
  if (hash.digest('hex') !== request.data.hash) fail('The staged pages have changed')
}

async function install(call: NativePages, request: Extract<PageRequest, PageLayout>, onStep?: PageProgress) {
  const { databasePages, data, pageSize } = request
  if (data instanceof Uint8Array) {
    const buffer = Buffer.from(data)
    try {
      call(WRITE, buffer, databasePages)
    } finally {
      buffer.fill(0)
    }
    return
  }
  const width = pageSize + 4
  const buffer = Buffer.alloc(Math.floor(BATCH_TARGET_BYTES / width) * width)
  const hash = createHash('sha256')
  const file = await open(data.path, 'r')
  try {
    const size = (await file.stat()).size
    let remaining = size
    if (!remaining || remaining % width) fail('Incomplete page file')
    while (remaining > 0) {
      if (Atomics.load(request.cancelled, 0)) fail('The group closed during installation')
      const chunk = buffer.subarray(0, Math.min(remaining, buffer.length))
      let offset = 0
      while (offset < chunk.length) {
        const { bytesRead } = await file.read(chunk, offset, chunk.length - offset)
        if (!bytesRead) fail('Incomplete page file')
        offset += bytesRead
      }
      hash.update(chunk)
      call(WRITE, chunk, databasePages)
      remaining -= chunk.length
      if (!request.previousId) onStep?.({ totalPages: size / width, remainingPages: remaining / width })
    }
    if (hash.digest('hex') !== data.hash) fail('The staged pages have changed')
  } finally {
    buffer.fill(0)
    await file.close()
  }
}

async function applyImage(
  db: Database,
  conn: SQLiteConnection,
  call: NativePages,
  info: ReturnType<typeof pageInfo>,
  request: Extract<PageRequest, PageLayout>,
  onStep?: PageProgress,
) {
  if (request.pageSize !== info.pageSize) fail('The databases have different page sizes')
  if (request.previousId) {
    if (request.previousId !== (await selectPageCommit(conn))?.commitId) fail('The previous commit has changed')
    if (await selectPageCommit(conn, request.commitId)) fail('The primary reused a commit ID')
  }
  if (request.kind === 'inspect') inspect(call, info, request, onStep)
  else {
    await install(call, request, onStep)
    call(request.previousId ? FINISH : REPLACE, EMPTY, request.databasePages)
  }
  const installed = await selectPageCommit(conn)
  if (
    request.commitId !== installed?.commitId ||
    request.sequence !== installed.sequence ||
    request.sequence !== (await selectMaxAssignedChangeSeq(conn))
  )
    fail('The installed pages do not match the advertised position')
  if (!request.previousId && db.pragma('quick_check', { simple: true }) !== 'ok') fail('The snapshot is corrupt')
  if (Atomics.load(request.cancelled, 0)) fail('The group closed during installation')
  return installed.commitId
}

async function operate(
  db: Database,
  conn: SQLiteConnection,
  call: NativePages,
  request: PageRequest,
  onStep?: PageProgress,
): Promise<PageImage> {
  const installing = request.kind === 'install' || request.kind === 'verify'
  const snapshot = request.kind === 'snapshot'
  let restoreSync: number | undefined
  if (request.kind === 'enable' || installing) {
    if (db.inTransaction) fail('A page transfer needs the database writer')
    const synchronous = Number(db.pragma('synchronous', { simple: true }))
    if (synchronous < 2) {
      db.pragma('synchronous = FULL')
      if (request.kind === 'verify') restoreSync = synchronous
    }
  }
  const begin = !db.inTransaction
  try {
    if (begin) db.exec(installing ? 'BEGIN IMMEDIATE' : 'BEGIN')
    db.pragma('page_count', { simple: true })
    const info = pageInfo(call)
    let installedCommitId: string | undefined
    let data: Uint8Array = EMPTY
    if (snapshot || request.kind === 'capture') {
      data = snapshot ? readPages(call, info, request.first) : readPages(call, info, undefined, request.prefixBytes)
    } else if (installing || request.kind === 'inspect') {
      installedCommitId = await applyImage(db, conn, call, info, request, onStep)
      if (request.following) {
        let previous = request
        for (const delta of request.following) {
          if (
            previous.kind !== 'install' ||
            !previous.previousId ||
            delta.previousId !== previous.commitId ||
            delta.sequence < previous.sequence
          )
            fail('The page commits are out of order')
          previous = { ...delta, kind: 'install', cancelled: request.cancelled }
          installedCommitId = await applyImage(db, conn, call, info, previous)
        }
      }
    }
    if (begin) db.exec(request.kind === 'verify' ? 'ROLLBACK' : 'COMMIT')
    return { pageSize: info.pageSize, databasePages: info.databasePages, serial: info.serial, data, installedCommitId }
  } finally {
    if (begin && db.inTransaction) db.exec('ROLLBACK')
    if (restoreSync !== undefined) db.pragma(`synchronous = ${restoreSync}`)
  }
}

/**
 * Connects page reads and writes to the SQLite handle that holds the file locks.
 * @param connection - The writer or snapshot connection.
 * @param db - The open database.
 * @internal
 */
export function bindDatabasePages(connection: SQLiteConnection, db: Database): void {
  const native = (db as Database & { replicationPages?: NativePages }).replicationPages
  if (native) bindPages(connection, (request, onStep) => operate(db, connection, native.bind(db), request, onStep))
}
