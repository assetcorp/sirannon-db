import { ENCRYPTION_CHANGED_AT_META_KEY, ENCRYPTION_KEY_ID_META_KEY } from '../encryption/key-metadata.js'
import { SirannonError } from '../errors.js'
import { META_TABLE, MIGRATIONS_TABLE } from '../internal-tables.js'
import {
  deleteMetaValuesExcept,
  dropSchemaObject,
  selectSirannonTablesAndTriggers,
  selectTableExists,
} from '../system-catalog/index.js'
import { checkpointLog } from './checkpoint.js'
import type { RebuiltDatabaseOpener } from './restore-apply.js'

const TABLES_KEPT_IN_A_NEW_DATABASE = new Set([META_TABLE, MIGRATIONS_TABLE])
const META_KEYS_KEPT_IN_A_NEW_DATABASE = [ENCRYPTION_KEY_ID_META_KEY, ENCRYPTION_CHANGED_AT_META_KEY] as const

/**
 * Drops every table and trigger whose name starts with `_sirannon` from a rebuilt database, apart from the settings
 * and migrations tables. In the same transaction, it deletes every setting apart from the key identifier and the time
 * of the last key change. It then checkpoints the write-ahead log into the file.
 *
 * @param openRebuilt - Opens the rebuilt database under its key.
 * @param buildPath - The path of the rebuilt database, before the restore renames it into place.
 * @returns A promise that settles once SQLite has checkpointed the log into the file.
 * @throws A `SirannonError` with `BACKUP_ERROR` when frames remain in the log after the checkpoint.
 * @internal
 */
export async function detachFromSourceHistory(openRebuilt: RebuiltDatabaseOpener, buildPath: string): Promise<void> {
  const conn = await openRebuilt(buildPath)
  try {
    await conn.transaction(async tx => {
      for (const object of await selectSirannonTablesAndTriggers(tx)) {
        if (object.type === 'table' && TABLES_KEPT_IN_A_NEW_DATABASE.has(object.name)) continue
        await dropSchemaObject(tx, object)
      }
      if (await selectTableExists(tx, META_TABLE)) await deleteMetaValuesExcept(tx, META_KEYS_KEPT_IN_A_NEW_DATABASE)
    })
    const checkpoint = await checkpointLog(conn)
    if (!checkpoint.emptied) {
      throw new SirannonError(
        `${checkpoint.framesInLog} frames remained in the log beside '${buildPath}' after Sirannon removed the replication history of the source database and checkpointed the log`,
        'BACKUP_ERROR',
      )
    }
  } finally {
    await conn.close()
  }
}
