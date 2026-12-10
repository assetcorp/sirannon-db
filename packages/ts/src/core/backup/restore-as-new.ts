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
 * Removes from a rebuilt database every table and trigger that Sirannon created apart from the settings and the
 * applied migrations, and every stored setting apart from the key identifier and the time of the last key change, in
 * one transaction, and then folds the write-ahead log into the file.
 *
 * @param openRebuilt - Opens the rebuilt database under its key.
 * @param buildPath - The rebuilt database, before the restore renames it into place.
 * @returns A promise that settles once the file holds no state of the database that the backups came from.
 * @throws A `SirannonError` with `BACKUP_ERROR` when the checkpoint leaves frames in the log.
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
        `The checkpoint after removing the source's replication history left ${checkpoint.framesInLog} frames in the log beside '${buildPath}'`,
        'BACKUP_ERROR',
      )
    }
  } finally {
    await conn.close()
  }
}
