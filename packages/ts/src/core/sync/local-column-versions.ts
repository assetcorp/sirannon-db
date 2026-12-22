import { selectDurablePushCursor } from '../cdc/device-retention.js'
import type { SQLiteConnection } from '../driver/types.js'
import { CHANGES_TABLE, META_TABLE } from '../internal-tables.js'
import { selectMaxChangeSeq, selectMetaValue, selectTableExists, upsertMetaValue } from '../system-catalog/index.js'
import { recordLocalColumnVersions } from './stamp-ops.js'
import { NODE_ID_META_KEY } from './stamper.js'
import { SEQ_STRING_RE } from './validators.js'

const COLUMN_VERSIONS_SEQ_META_KEY = 'device_sync_column_versions_seq'

const acceptEveryChange = (): void => {}

/**
 * Records the column versions of every local change in the log that has none yet, so that a pulled change resolves its
 * conflicts against the local writes.
 *
 * @param tx - The connection of the transaction that applies the pulled change.
 * @param localNodeId - The ID that this node stamps on its changes.
 * @internal
 */
export async function catchUpLocalColumnVersions(tx: SQLiteConnection, localNodeId: string): Promise<void> {
  const afterSeq = (await selectVersionedSeq(tx)) ?? 0n
  const latestSeq = await selectMaxChangeSeq(tx, CHANGES_TABLE)
  if (latestSeq <= afterSeq) return
  await recordLocalColumnVersions(tx, CHANGES_TABLE, localNodeId, afterSeq)
  await upsertMetaValue(tx, COLUMN_VERSIONS_SEQ_META_KEY, latestSeq.toString())
}

/**
 * Records the column versions of the local changes that a transaction is about to delete from the log, which
 * {@link catchUpLocalColumnVersions} could not read afterwards. A database that has never synced keeps none.
 *
 * @param tx - The connection of the transaction that deletes the changes.
 * @param localNodeId - The ID that this node stamps on its changes, or `null` to read it from the database.
 * @param through - The highest sequence that the transaction deletes.
 * @internal
 */
export async function keepColumnVersionsOfDeletedChanges(
  tx: SQLiteConnection,
  localNodeId: string | null,
  through: bigint,
): Promise<void> {
  if (!(await selectTableExists(tx, META_TABLE))) return
  const versioned = await selectVersionedSeq(tx)
  if (versioned === null && (await selectDurablePushCursor(tx)) === null) return
  const afterSeq = versioned ?? 0n
  if (through <= afterSeq) return
  const nodeId = localNodeId ?? (await selectMetaValue(tx, NODE_ID_META_KEY))
  if (nodeId === null) return
  const readsInPages = through - afterSeq > 1n ? afterSeq : afterSeq - 1n
  await recordLocalColumnVersions(tx, CHANGES_TABLE, nodeId, readsInPages, acceptEveryChange, through)
  await upsertMetaValue(tx, COLUMN_VERSIONS_SEQ_META_KEY, through.toString())
}

async function selectVersionedSeq(conn: SQLiteConnection): Promise<bigint | null> {
  const recorded = await selectMetaValue(conn, COLUMN_VERSIONS_SEQ_META_KEY)
  return recorded !== null && SEQ_STRING_RE.test(recorded) ? BigInt(recorded) : null
}
