import { link, mkdir, open, readdir, readFile, rm, stat, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import type { PageStore } from '../../core/storage/types.js'

export type StoreCall = keyof PageStore
export type Pieces = Map<number, Uint8Array>

export const STORE_FAILURE = 'connect ECONNREFUSED 10.20.30.40:9000'

export interface MemoryPageStore extends PageStore {
  readonly traffic: { requests: number; writes: number; bytesRead: number }
  outage: boolean
  beforeCall: ((call: StoreCall, name: string, index: number) => Promise<void> | void) | null
  piecesOf(name: string): Pieces
}

export function memoryPageStore(): MemoryPageStore {
  const names = new Map<string, Pieces>()
  const piecesOf = (name: string): Pieces => {
    const known = names.get(name)
    if (known) return known
    const created: Pieces = new Map()
    names.set(name, created)
    return created
  }
  const pieceOf = (name: string, index: number): Uint8Array => {
    const piece = piecesOf(name).get(index)
    if (!piece) throw new Error(`The store holds no piece ${index} of '${name}'`)
    return piece
  }
  const store: MemoryPageStore = {
    traffic: { requests: 0, writes: 0, bytesRead: 0 },
    outage: false,
    beforeCall: null,
    piecesOf,
    async writePiece(name, index, bytes) {
      await enter('writePiece', name, index)
      piecesOf(name).set(index, new Uint8Array(bytes))
    },
    async writePieceIfAbsent(name, index, bytes) {
      await enter('writePieceIfAbsent', name, index)
      if (piecesOf(name).has(index)) return false
      store.traffic.writes++
      piecesOf(name).set(index, new Uint8Array(bytes))
      return true
    },
    async readPiece(name, index) {
      await enter('readPiece', name, index)
      const piece = pieceOf(name, index)
      store.traffic.bytesRead += piece.byteLength
      return piece.slice()
    },
    async readPieceRange(name, index, offset, length) {
      await enter('readPieceRange', name, index)
      store.traffic.bytesRead += length
      return pieceOf(name, index).slice(offset, offset + length)
    },
    async listPieces(name) {
      await enter('listPieces', name, -1)
      return [...piecesOf(name)].map(([index, bytes]) => ({ index, byteLength: bytes.byteLength }))
    },
    async deletePiece(name, index) {
      await enter('deletePiece', name, index)
      piecesOf(name).delete(index)
    },
  }
  async function enter(call: StoreCall, name: string, index: number): Promise<void> {
    store.traffic.requests++
    await store.beforeCall?.(call, name, index)
    if (store.outage) throw new Error(STORE_FAILURE)
  }
  return store
}

export interface FolderPageStore extends PageStore {
  outage: boolean
  piecesOf(name: string): Promise<Pieces>
}

export async function folderPageStore(directory: string): Promise<FolderPageStore> {
  await mkdir(directory, { recursive: true })
  let staged = 0
  const fileOf = (name: string, index: number) => join(directory, `${encodeURIComponent(name)}@${index}`)
  const reach = () => {
    if (store.outage) throw new Error(STORE_FAILURE)
  }
  const place = async (name: string, index: number, bytes: Uint8Array): Promise<boolean> => {
    const temporary = join(directory, `staged-${process.pid}-${staged++}`)
    await writeFile(temporary, bytes)
    try {
      await link(temporary, fileOf(name, index))
      return true
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'EEXIST') return false
      throw err
    } finally {
      await rm(temporary, { force: true })
    }
  }
  const indexesOf = async (name: string): Promise<number[]> => {
    const prefix = `${encodeURIComponent(name)}@`
    return (await readdir(directory))
      .filter(file => file.startsWith(prefix))
      .map(file => Number(file.slice(prefix.length)))
  }
  const store: FolderPageStore = {
    outage: false,
    async piecesOf(name) {
      const pieces: Pieces = new Map()
      for (const index of await indexesOf(name)) {
        const bytes = await readFile(fileOf(name, index)).catch(() => null)
        if (bytes) pieces.set(index, bytes)
      }
      return pieces
    },
    async writePiece(name, index, bytes) {
      reach()
      await rm(fileOf(name, index), { force: true })
      await place(name, index, bytes)
    },
    async writePieceIfAbsent(name, index, bytes) {
      reach()
      return place(name, index, bytes)
    },
    async readPiece(name, index) {
      reach()
      return readFile(fileOf(name, index))
    },
    async readPieceRange(name, index, offset, length) {
      reach()
      const file = await open(fileOf(name, index))
      try {
        const bytes = new Uint8Array(length)
        const { bytesRead } = await file.read(bytes, 0, length, offset)
        return bytes.subarray(0, bytesRead)
      } finally {
        await file.close()
      }
    },
    async listPieces(name) {
      reach()
      const listed: { index: number; byteLength: number }[] = []
      for (const index of await indexesOf(name)) {
        const info = await stat(fileOf(name, index)).catch(() => null)
        if (info) listed.push({ index, byteLength: info.size })
      }
      return listed
    },
    async deletePiece(name, index) {
      reach()
      await rm(fileOf(name, index), { force: true })
    },
  }
  return store
}
