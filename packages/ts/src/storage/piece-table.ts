import type { PieceRecord } from './format.js'

const SMALL_PIECE_BYTES = 1024 * 1024
const MOST_SMALL_PIECES = 64
const LEAST_DEAD_BYTES = 1024 * 1024

/**
 * Counts, for each piece of a database, the bytes that the newest root refers to, so that an upload can find the
 * pieces to rewrite and the pieces to delete.
 *
 * @internal
 */
export class PieceTable {
  private readonly pieces: Map<number, PieceRecord>

  constructor(records: Iterable<PieceRecord>) {
    this.pieces = new Map(Array.from(records, record => [record.piece, { ...record }]))
  }

  /** Returns a copy that an upload can change without an effect on this table. */
  copy(): PieceTable {
    return new PieceTable(this.pieces.values())
  }

  /** The number of pieces in the table. */
  get size(): number {
    return this.pieces.size
  }

  /** Returns every record in the order of its piece. */
  records(): PieceRecord[] {
    return [...this.pieces.values()].sort((a, b) => a.piece - b.piece)
  }

  /**
   * Counts bytes that an upload adds to a piece.
   *
   * @param piece - The index of the piece.
   * @param length - The number of bytes.
   */
  add(piece: number, length: number): void {
    const record = this.pieces.get(piece)
    if (record) record.liveBytes += length
    else this.pieces.set(piece, { piece, byteLength: 0, liveBytes: length })
  }

  /**
   * Records the length of a piece once its content is complete.
   *
   * @param piece - The index of the piece.
   * @param byteLength - The length of the piece in the store.
   */
  setLength(piece: number, byteLength: number): void {
    const record = this.pieces.get(piece)
    if (record) record.byteLength = byteLength
    else this.pieces.set(piece, { piece, byteLength, liveBytes: 0 })
  }

  /**
   * Returns the length of a piece in the store.
   *
   * @param piece - The index of the piece.
   * @returns The length, or zero for a piece that the table lacks.
   */
  lengthOf(piece: number): number {
    return this.pieces.get(piece)?.byteLength ?? 0
  }

  /**
   * Counts bytes that the next root leaves out.
   *
   * @param piece - The index of the piece that holds the bytes.
   * @param length - The number of bytes.
   */
  release(piece: number, length: number): void {
    const record = this.pieces.get(piece)
    if (record) record.liveBytes = Math.max(0, record.liveBytes - length)
  }

  /** Returns every piece without a live byte. */
  unused(): number[] {
    return this.records()
      .filter(record => record.liveBytes === 0)
      .map(record => record.piece)
  }

  /** Removes a piece that the store holds no more. */
  forget(piece: number): void {
    this.pieces.delete(piece)
  }

  /**
   * Returns the pieces whose live bytes the next upload moves into a new piece. They are the emptiest pieces while the
   * pieces hold more than twice their live bytes, and otherwise the small pieces once there are many of them.
   *
   * @param maxBytes - The most live bytes to move.
   * @returns The pieces to rewrite.
   */
  rewritable(maxBytes: number): PieceRecord[] {
    const used = this.records().filter(record => record.liveBytes > 0)
    let live = 0
    let held = 0
    for (const record of used) {
      live += record.liveBytes
      held += record.byteLength
    }
    const chosen: PieceRecord[] = []
    let moved = 0
    const choose = (record: PieceRecord): boolean => {
      if (moved + record.liveBytes > maxBytes) return false
      moved += record.liveBytes
      chosen.push(record)
      return true
    }
    if (held > live * 2 && held - live > LEAST_DEAD_BYTES) {
      used.sort((a, b) => a.liveBytes / a.byteLength - b.liveBytes / b.byteLength)
      for (const record of used) {
        if (held <= live * 2 || !choose(record)) break
        held -= record.byteLength - record.liveBytes
      }
      return chosen
    }
    const small = used.filter(record => record.byteLength < SMALL_PIECE_BYTES)
    if (small.length <= MOST_SMALL_PIECES) return chosen
    small.sort((a, b) => a.liveBytes - b.liveBytes)
    for (const record of small) if (!choose(record)) break
    return chosen
  }
}
