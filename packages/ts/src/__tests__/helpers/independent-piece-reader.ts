import { createHash, createHmac, hkdfSync } from 'node:crypto'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { readWithIndependentAegis } from './independent-aegis.js'
import { readWithStockSqlite } from './independent-sqlcipher.js'

const TRAILER_BYTES = 40
const TRAILER_MAGIC = 'SIRPAGE1'
const INDEX_ENTRY_BYTES = 24
const ENTRIES_IN_A_BLOCK = 512
const PROOF_BYTES = 32
const COMPLETE_ROOT = 1
const JOURNAL_VERSION_OFFSETS = [18, 19] as const

export interface RebuiltDatabase {
  rootPiece: number
  term: bigint
  pages: number
  pageSize: number
  file: Buffer
}

interface Root {
  piece: number
  term: bigint
  pageSize: number
  pages: number
  depth: number
  index: Buffer
}

function proofOf(body: Buffer, key: Uint8Array | null): Buffer {
  if (key === null) return createHash('sha256').update(body).digest()
  const derived = Buffer.from(hkdfSync('sha256', key, new Uint8Array(0), 'sirannon storage root', 32))
  return createHmac('sha256', derived).update(body).digest()
}

function newestCompleteRoot(pieces: ReadonlyMap<number, Uint8Array>, key: Uint8Array | null): Root {
  for (const piece of [...pieces.keys()].sort((a, b) => b - a)) {
    const bytes = Buffer.from(pieces.get(piece) ?? [])
    const trailer = bytes.subarray(-TRAILER_BYTES)
    if (trailer.toString('latin1', 32) !== TRAILER_MAGIC) throw new Error(`Piece ${piece} has an unknown trailer`)
    const rootLength = trailer.readUInt32BE(28)
    if (rootLength === 0) continue
    const root = bytes.subarray(bytes.length - TRAILER_BYTES - rootLength, bytes.length - TRAILER_BYTES)
    const body = root.subarray(0, -PROOF_BYTES)
    if (root.readUInt32BE(0) !== 1) throw new Error(`Piece ${piece} has a root of format ${root.readUInt32BE(0)}`)
    if (!proofOf(body, key).equals(root.subarray(-PROOF_BYTES))) throw new Error(`Piece ${piece} has a false proof`)
    if (root.readUInt32BE(4) !== COMPLETE_ROOT) continue
    return {
      piece,
      term: root.readBigInt64BE(40),
      pageSize: root.readUInt32BE(80),
      pages: root.readUInt32BE(84),
      depth: root.readUInt32BE(88),
      index: root.subarray(92, 92 + INDEX_ENTRY_BYTES),
    }
  }
  throw new Error('The store holds no complete root')
}

function shortDigest(...parts: Uint8Array[]): Buffer {
  const hash = createHash('sha256')
  for (const part of parts) hash.update(part)
  return hash.digest().subarray(0, 16)
}

export function rebuildFromPieces(
  pieces: ReadonlyMap<number, Uint8Array>,
  key: Uint8Array | null = null,
): RebuiltDatabase {
  const root = newestCompleteRoot(pieces, key)
  const { pageSize, pages, depth } = root
  const file = Buffer.alloc(pages * pageSize)
  const bytesAt = (entry: Buffer, length: number): Buffer => {
    const index = entry.readUInt32BE(0)
    const piece = pieces.get(index)
    if (!piece) throw new Error(`The newest root needs piece ${index}, which the store lacks`)
    const offset = entry.readUInt32BE(4)
    return Buffer.from(piece.subarray(offset, offset + length))
  }
  const read = (entry: Buffer, level: number, position: number): void => {
    if (level === 0) {
      const page = bytesAt(entry, pageSize)
      const number = Buffer.alloc(4)
      number.writeUInt32BE(position + 1)
      if (!shortDigest(number, page).equals(entry.subarray(8))) throw new Error(`Page ${position + 1} fails its digest`)
      file.set(page, position * pageSize)
      return
    }
    const below = Math.ceil(pages / ENTRIES_IN_A_BLOCK ** (level - 1))
    const first = position * ENTRIES_IN_A_BLOCK
    const count = Math.min(ENTRIES_IN_A_BLOCK, below - first)
    const block = bytesAt(entry, count * INDEX_ENTRY_BYTES)
    if (!shortDigest(block).equals(entry.subarray(8))) {
      throw new Error(`Block ${position} of level ${level} fails its digest`)
    }
    for (let at = 0; at < count; at++) {
      read(block.subarray(at * INDEX_ENTRY_BYTES, (at + 1) * INDEX_ENTRY_BYTES), level - 1, first + at)
    }
  }
  if (pages > 0) read(root.index, depth, 0)
  return { rootPiece: root.piece, term: root.term, pages, pageSize, file }
}

export function readFromPieces<T>(pieces: ReadonlyMap<number, Uint8Array>, key: Uint8Array | null, sql: string): T[] {
  const { file } = rebuildFromPieces(pieces, key)
  const directory = mkdtempSync(join(tmpdir(), 'sirannon-piece-oracle-'))
  const path = join(directory, 'rebuilt.db')
  try {
    if (key === null) for (const offset of JOURNAL_VERSION_OFFSETS) file[offset] = 1
    writeFileSync(path, file)
    return key === null ? readWithStockSqlite<T>(path, sql) : readWithIndependentAegis<T>(path, key, sql)
  } finally {
    rmSync(directory, { recursive: true, force: true })
  }
}
