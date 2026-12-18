import type { SQLiteConnection } from '../driver/types.js'
import { SirannonError } from '../errors.js'
import { EncryptionError } from './errors.js'
import { assertSameWriter, type KeyChangeCapture, keyChangeAborted } from './key-change-round.js'
import { startTriggerCapture } from './key-change-trigger-capture.js'

const SMALL_SESSION_ROUND_BYTES = 256 * 1024
const SESSION_ROWID_NAME = '_rowid_'

async function columnHidesSessionRowid(writer: SQLiteConnection): Promise<boolean> {
  const row = await (
    await writer.prepare(
      "SELECT 1 FROM pragma_table_list AS t, pragma_table_xinfo(t.name, t.schema) AS c WHERE t.schema = 'main' AND t.wr = 0 AND t.type IN ('table', 'shadow') AND lower(c.name) = ? LIMIT 1",
    )
  ).get(SESSION_ROWID_NAME)
  return row !== undefined
}

async function applySession(target: SQLiteConnection, changes: Uint8Array): Promise<void> {
  if (changes.byteLength === 0) return
  const apply = target.applyCapturedChanges
  if (!apply) {
    throw new EncryptionError(
      'The driver opens connections that cannot apply recorded changes, so a key change cannot run on it',
      'ENCRYPTION_UNSUPPORTED',
    )
  }
  try {
    await apply.call(target, changes)
  } catch (err) {
    if (err instanceof SirannonError) throw err
    throw keyChangeAborted('A write committed during the key change could not be applied exactly to the new file', err)
  }
}

function startSessionCapture(
  writer: SQLiteConnection,
  take: () => Promise<Uint8Array>,
  stop: () => Promise<void>,
): KeyChangeCapture {
  return {
    async drain(current) {
      assertSameWriter(writer, current)
      const changes = await take()
      return {
        small: changes.byteLength <= SMALL_SESSION_ROUND_BYTES,
        apply: target => applySession(target, changes),
      }
    },
    finish: async () => undefined,
    stop,
  }
}

/**
 * Starts recording the writes that commit on the writer: through SQLite's session extension where the driver's
 * connections expose it, and otherwise through temporary triggers that record the key of each row that a write
 * touches. The session identifies each row of a rowid table by its rowid, which it reads as `_rowid_`, so a database
 * with a rowid table that has a column of that name takes the triggers, which read the rowid under a free name.
 *
 * @param writer - The original's writer, with writes held.
 * @returns The capture.
 * @internal
 */
export async function startKeyChangeCapture(writer: SQLiteConnection): Promise<KeyChangeCapture> {
  const { startChangeCapture, takeCapturedChanges, stopChangeCapture } = writer
  if (!startChangeCapture || !takeCapturedChanges || !stopChangeCapture) return startTriggerCapture(writer)
  if (await columnHidesSessionRowid(writer)) return startTriggerCapture(writer)
  await startChangeCapture.call(writer)
  return startSessionCapture(
    writer,
    () => takeCapturedChanges.call(writer),
    () => stopChangeCapture.call(writer),
  )
}
