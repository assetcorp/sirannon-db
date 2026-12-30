import { type CheckpointResult, checkpointLog } from './checkpoint.js'
import type { BackupCycleRequest } from './cycle-options.js'

const CHECKPOINT_TRIES = 3
const UPLOAD_READS_THE_FILE: CheckpointResult = { busy: true, framesInLog: 0, framesCheckpointed: 0, emptied: false }

/**
 * The steps of a turn that surround its checkpoint, each of which has the writer to itself.
 *
 * @internal
 */
export interface CheckpointSteps {
  /** Copies the frames out of the log before the checkpoint. */
  capture?: () => Promise<void>
  /** Records the result of the checkpoint. */
  record?: (result: CheckpointResult) => Promise<void>
}

/**
 * Checkpoints the write-ahead log while no other operation holds the writer.
 *
 * An upload to an object store can read the database file at that moment, and SQLite then has to leave the log as it is.
 * This function waits for the upload without the writer, and tries up to three times. When an upload reads the file at
 * the last try as well, the turn captures the log and leaves its checkpoint to the next turn.
 *
 * @param request - The functions of the cycle that hold the writer and report the checkpoint.
 * @param steps - The steps before and after the checkpoint.
 * @internal
 */
export async function checkpointInTurn(
  request: Pick<BackupCycleRequest, 'runExclusive' | 'acquireWriter' | 'keptLog' | 'onCheckpoint'>,
  { capture, record }: CheckpointSteps = {},
): Promise<void> {
  const { keptLog } = request
  const turn = { waits: false }
  for (let attempt = 1; attempt === 1 || turn.waits; attempt++) {
    turn.waits = false
    await keptLog?.untilFree()
    await request.runExclusive(async () => {
      const isFree = keptLog?.isFree !== false
      if (!isFree && attempt < CHECKPOINT_TRIES) {
        turn.waits = true
        return
      }
      await capture?.()
      if (isFree) await keptLog?.release()
      const result = isFree ? await checkpointLog(request.acquireWriter()) : UPLOAD_READS_THE_FILE
      await record?.(result)
      request.onCheckpoint?.({ ...result })
    })
  }
}
