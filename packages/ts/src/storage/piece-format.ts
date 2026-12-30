import { StorageError } from '../core/storage/errors.js'
import { DIRECTORY_ENTRY_BYTES, type DirectoryEntry, type PieceTrailer, TRAILER_BYTES } from './format.js'

const ID_BYTES = 16
const TRAILER_MAGIC = Buffer.from('SIRPAGE1', 'latin1')

function bufferOver(bytes: Uint8Array): Buffer {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)
}

/**
 * Returns the last bytes of a piece, which describe its content.
 *
 * @param directory - The pages and blocks in the piece, in the order of their bytes.
 * @param root - The encoded root, or `null` for a piece without one.
 * @param term - The term of the writer.
 * @param writerId - The identifier of the writer.
 * @returns The directory, the root, and the trailer.
 * @internal
 */
export function encodePieceEnd(
  directory: readonly DirectoryEntry[],
  root: Buffer | null,
  term: bigint,
  writerId: string,
): Buffer {
  const entries = Buffer.alloc(directory.length * DIRECTORY_ENTRY_BYTES)
  let at = 0
  for (const entry of directory) {
    at = entries.writeUInt32BE(entry.level, at)
    at = entries.writeUInt32BE(entry.number, at)
    at = entries.writeUInt32BE(entry.length, at)
  }
  const trailer = Buffer.alloc(TRAILER_BYTES)
  at = trailer.writeBigInt64BE(term, 0)
  at += trailer.write(writerId, at, 'hex')
  at = trailer.writeUInt32BE(directory.length, at)
  at = trailer.writeUInt32BE(root?.length ?? 0, at)
  trailer.set(TRAILER_MAGIC, at)
  return Buffer.concat(root === null ? [entries, trailer] : [entries, root, trailer])
}

/**
 * Returns the fields in the last 40 bytes of a piece.
 *
 * @param bytes - The last bytes of the piece.
 * @returns The trailer.
 * @throws A `StorageError` with `STORAGE_CORRUPT` when the bytes are no trailer.
 * @internal
 */
export function decodeTrailer(bytes: Uint8Array): PieceTrailer {
  const trailer = bufferOver(bytes).subarray(-TRAILER_BYTES)
  if (
    trailer.length !== TRAILER_BYTES ||
    !trailer.subarray(TRAILER_BYTES - TRAILER_MAGIC.length).equals(TRAILER_MAGIC)
  ) {
    throw new StorageError(
      'The object store holds a piece that Sirannon cannot read under the name of this database',
      'STORAGE_CORRUPT',
    )
  }
  return {
    term: trailer.readBigInt64BE(0),
    writerId: trailer.toString('hex', 8, 8 + ID_BYTES),
    directoryCount: trailer.readUInt32BE(8 + ID_BYTES),
    rootLength: trailer.readUInt32BE(12 + ID_BYTES),
  }
}

/**
 * Returns the entries in the directory of a piece.
 *
 * @param bytes - The bytes of the directory.
 * @returns The pages and blocks in the piece, in the order of their bytes.
 * @internal
 */
export function decodeDirectory(bytes: Uint8Array): DirectoryEntry[] {
  const buffer = bufferOver(bytes)
  const entries: DirectoryEntry[] = []
  for (let at = 0; at < buffer.length; at += DIRECTORY_ENTRY_BYTES) {
    entries.push({
      level: buffer.readUInt32BE(at),
      number: buffer.readUInt32BE(at + 4),
      length: buffer.readUInt32BE(at + 8),
    })
  }
  return entries
}
