import { createHash } from 'node:crypto'
import { open, rm } from 'node:fs/promises'
import { randomHex } from '../random-hex.js'
import { reportQuietly } from './cycle-callbacks.js'
import type { DatabaseSnapshot } from './database-snapshot.js'
import { destinationPieceError } from './pieces.js'
import {
  assertPieceBytes,
  type BackupProgress,
  type BackupRunReport,
  type BackupRunRequest,
  DEFAULT_PIECE_BYTES,
  defaultDestinationName,
} from './report.js'
import { writeFully } from './write-fully.js'

async function* cutIntoPieces(
  parts: AsyncIterable<Uint8Array>,
  pieceBytes: number,
  totalBytes: number,
): AsyncGenerator<Uint8Array> {
  let bytesLeft = totalBytes
  let piece = new Uint8Array(Math.min(pieceBytes, bytesLeft))
  let filled = 0
  for await (const part of parts) {
    for (let offset = 0; offset < part.byteLength; ) {
      const taken = part.subarray(offset, offset + piece.byteLength - filled)
      piece.set(taken, filled)
      filled += taken.byteLength
      offset += taken.byteLength
      if (filled < piece.byteLength) continue
      yield piece
      bytesLeft -= filled
      piece = new Uint8Array(Math.min(pieceBytes, bytesLeft))
      filled = 0
    }
  }
}

/**
 * Copies a database from its snapshot to a destination, one piece at a time, so the copy needs no local disk and no
 * SQLite connection.
 *
 * @param snapshot - The whole database at one commit.
 * @param request - The destination, the name, the piece size, and the progress callback of the backup.
 * @returns The report of the backup, with the time of that commit.
 * @internal
 */
export async function copySnapshotToDestination(
  snapshot: DatabaseSnapshot,
  request: BackupRunRequest,
): Promise<BackupRunReport> {
  const runId = randomHex(8)
  const name = request.name ?? defaultDestinationName()
  const pieceBytes = request.pieceBytes ?? DEFAULT_PIECE_BYTES
  assertPieceBytes(pieceBytes)

  const { pageSize, pageCount, takenAt } = snapshot
  const totalBytes = pageSize * pageCount
  const digest = request.fingerprint === false ? null : createHash('sha256')
  const startedAt = Date.now()
  let transferMs = 0
  let pieceCount = 0
  let bytesWritten = 0

  const emit = (phase: BackupProgress['phase'], bytesTaken: number) =>
    reportQuietly(request.onProgress, {
      runId,
      phase,
      totalPages: pageCount,
      remainingPages: Math.ceil((totalBytes - bytesTaken) / pageSize),
      restarts: 0,
      piecesWritten: pieceCount,
      bytesWritten,
    })

  for await (const piece of cutIntoPieces(snapshot.read(), pieceBytes, totalBytes)) {
    const { byteLength } = piece
    const bytesTaken = bytesWritten + byteLength
    emit('copy', bytesTaken)
    digest?.update(piece)
    const writeStartedAt = Date.now()
    try {
      await request.destination.writePiece(name, pieceCount, piece)
    } catch (err) {
      throw destinationPieceError(name, pieceCount, err)
    }
    transferMs += Date.now() - writeStartedAt
    pieceCount++
    bytesWritten = bytesTaken
    emit('transfer', bytesTaken)
  }

  const finishedAt = Date.now()
  const durationMs = finishedAt - startedAt
  return {
    runId,
    databaseId: request.databaseId,
    sourcePath: request.sourcePath,
    kind: 'full',
    chainId: request.chainId ?? randomHex(8),
    route: 'streamed',
    destinationName: name,
    startedAt,
    finishedAt,
    capturedAt: takenAt,
    durationMs,
    copyMs: durationMs - transferMs,
    transferMs,
    pageCount,
    pageSize,
    bytesWritten,
    pieceCount,
    pieceBytes,
    restarts: 0,
    ...(digest === null ? {} : { fingerprint: digest.digest('hex') }),
  }
}

/**
 * Writes a database from its snapshot to a new local file, and deletes the file when the copy fails.
 *
 * @param snapshot - The whole database at one commit.
 * @param path - The path of the file, where no file exists.
 * @returns The size of the file, in bytes.
 * @internal
 */
export async function writeSnapshotFile(snapshot: DatabaseSnapshot, path: string): Promise<number> {
  const file = await open(path, 'wx')
  let offset = 0
  try {
    for await (const part of snapshot.read()) {
      await writeFully(file, path, part, part.byteLength, offset)
      offset += part.byteLength
    }
    await file.sync()
    await file.close()
  } catch (err) {
    await file.close().catch(() => undefined)
    await rm(path, { force: true }).catch(() => undefined)
    throw err
  }
  return offset
}
