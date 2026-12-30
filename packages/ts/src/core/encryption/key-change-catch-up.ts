import type { ConnectionPool } from '../connection-pool.js'
import type { SQLiteConnection } from '../driver/types.js'
import type { WriterLock } from '../writer-lock.js'
import type { KeyChangeProgress } from './key-change-job.js'
import { type KeyChangeCapture, keyChangeAborted } from './key-change-round.js'
import { assertSchemaUnchanged } from './key-change-steps.js'

const MAX_CATCH_UP_ROUNDS = 16

/**
 * What {@link catchUpWithWrites} needs from the key change or the compaction that calls it.
 *
 * @internal
 */
export interface CatchUpParts {
  pool: ConnectionPool
  writerLock: WriterLock
  progress: KeyChangeProgress
  /** The schema version of the original at the commit of the copy. */
  schemaVersion: bigint
  /** The record of the writes since that commit. */
  capture: KeyChangeCapture
  /** The connection to the new file. */
  target: SQLiteConnection
  /** Called after each round. */
  afterRound?: () => Promise<void>
}

/**
 * Throws when the database starts to close, so that a key change or a compaction ends at its next step.
 *
 * @param progress - Reports whether the database is closing.
 * @throws An `EncryptionError` with `ENCRYPTION_CHANGE_ABORTED`.
 * @internal
 */
export function assertDatabaseOpen(progress: KeyChangeProgress): void {
  if (progress.cancelled) throw keyChangeAborted('The database closes before the key change ends')
}

/**
 * Applies the recorded writes to the new file in rounds while the original takes more of them, until a round is small
 * enough for the caller to apply the next one with writes held.
 *
 * @param parts - The original, the new file, and the record of the writes.
 * @returns The number of rounds.
 * @internal
 */
export async function catchUpWithWrites(parts: CatchUpParts): Promise<number> {
  const { pool, writerLock, progress, schemaVersion, capture, target, afterRound } = parts
  progress.update({ state: 'catching-up', rounds: 0 })
  for (let round = 1; ; round++) {
    assertDatabaseOpen(progress)
    const drained = await writerLock.run(async () => {
      const writer = pool.acquireWriter()
      await assertSchemaUnchanged(writer, schemaVersion)
      return capture.drain(writer)
    })
    await drained.apply(target)
    await afterRound?.()
    progress.update({ rounds: round })
    if (drained.small || round === MAX_CATCH_UP_ROUNDS) return round
  }
}
