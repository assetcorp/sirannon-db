import { selectDurablePushCursor } from '../cdc/device-retention.js'
import type { SQLiteConnection } from '../driver/types.js'
import { CHANGES_TABLE, DEVICE_CURSORS_TABLE, META_TABLE } from '../internal-tables.js'
import {
  ensureColumnVersionsTable,
  selectMaxChangeSeq,
  selectMetaValue,
  selectServerSettings,
  selectTableExists,
  upsertMetaValue,
} from '../system-catalog/index.js'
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
  const versioned = await selectVersionedSeq(tx)
  const afterSeq = versioned ?? 0n
  const latestSeq = await selectMaxChangeSeq(tx, CHANGES_TABLE)
  if (versioned !== null && latestSeq <= afterSeq) return
  await recordLocalColumnVersions(tx, CHANGES_TABLE, localNodeId, { afterSeq })
  await upsertMetaValue(tx, COLUMN_VERSIONS_SEQ_META_KEY, latestSeq.toString())
}

/**
 * Records the column versions of the local changes that a transaction is about to delete from the log, which
 * {@link catchUpLocalColumnVersions} could not read afterwards. A database that takes no part in device sync keeps
 * none, which it shows by a server that accepts no pushes and by a file that holds no trace of an earlier sync or of a
 * server that accepted pushes.
 *
 * @param tx - The connection of the transaction that deletes the changes, in a database that holds a change log.
 * @param options - The ID that this node stamps on its changes, or `null` to read it from the database, whether a
 * server accepts pushes from devices, and the highest sequence that the transaction deletes.
 * @internal
 */
export async function keepColumnVersionsOfDeletedChanges(
  tx: SQLiteConnection,
  options: { localNodeId: string | null; acceptsDeviceSync: boolean; through: bigint },
): Promise<void> {
  const { through } = options
  if (!(await selectTableExists(tx, META_TABLE))) return
  const versioned = await selectVersionedSeq(tx)
  if (versioned === null && !options.acceptsDeviceSync && !(await hasSynced(tx))) return
  const afterSeq = versioned ?? 0n
  if (through <= afterSeq) return
  const nodeId = options.localNodeId ?? (await selectMetaValue(tx, NODE_ID_META_KEY))
  if (nodeId === null) return
  await ensureColumnVersionsTable(tx)
  const readsInPages = through - afterSeq > 1n ? afterSeq : afterSeq - 1n
  await recordLocalColumnVersions(tx, CHANGES_TABLE, nodeId, {
    afterSeq: readsInPages,
    through,
    check: acceptEveryChange,
    skipsMissingTables: options.localNodeId !== null,
  })
  await upsertMetaValue(tx, COLUMN_VERSIONS_SEQ_META_KEY, through.toString())
}

async function hasSynced(conn: SQLiteConnection): Promise<boolean> {
  if ((await selectDurablePushCursor(conn)) !== null || (await selectTableExists(conn, DEVICE_CURSORS_TABLE))) {
    return true
  }
  return (await selectServerSettings(conn))?.acceptsDeviceSync === true
}

async function selectVersionedSeq(conn: SQLiteConnection): Promise<bigint | null> {
  const recorded = await selectMetaValue(conn, COLUMN_VERSIONS_SEQ_META_KEY)
  return recorded !== null && SEQ_STRING_RE.test(recorded) ? BigInt(recorded) : null
}
