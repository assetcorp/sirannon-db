import type { DatabaseFileSystem } from '../driver/file-system.js'
import type { SQLiteDriver } from '../driver/types.js'
import {
  ensureLocalRolledBackChangesTable,
  localRolledBackChangesPath,
  prepareUpsertLocalRolledBackChange,
  selectLocalRolledBackChangeRows,
} from '../system-catalog/local-rolled-back-changes-table.js'
import { keyChangeFilePath, removeKeyChangeFile } from './key-change-files.js'
import type { EncryptionKeyring } from './keyring.js'

const STORE_ROWS_PER_COPY = 256
const STORE_SIDE_FILE_SUFFIXES = ['-wal', '-shm', '-journal'] as const

/**
 * Copies the database's store of rolled-back changes, where one exists, to a new file under the target key of a key
 * change, so that the store opens under the same key as the database once the key change moves both new files into
 * place. The caller holds every writer and connection of the store's database, so no write reaches the store meanwhile.
 *
 * @param driver - The driver that opens the store and its copy.
 * @param files - The driver's file operations.
 * @param path - The database file.
 * @param current - The keyring that opens the store now.
 * @param target - The keyring of the target key.
 * @returns A promise that settles once SQLite has committed the copy to disk.
 * @internal
 */
export async function copyLocalStoreUnderTargetKey(
  driver: SQLiteDriver,
  files: DatabaseFileSystem,
  path: string,
  current: EncryptionKeyring,
  target: EncryptionKeyring,
): Promise<void> {
  const store = localRolledBackChangesPath(path)
  await removeKeyChangeFile(files, store)
  if (!(await files.exists(store))) return
  const source = await current.openWith(keyed => driver.open(store, { walMode: true, synchronous: 'full', ...keyed }))
  try {
    const copy = await target.openWith(keyed =>
      driver.open(keyChangeFilePath(store), { walMode: false, synchronous: 'full', ...keyed }),
    )
    try {
      await ensureLocalRolledBackChangesTable(copy)
      await copy.transaction(async tx => {
        const keep = await prepareUpsertLocalRolledBackChange(tx)
        let after = 0n
        for (;;) {
          const rows = await selectLocalRolledBackChangeRows(source, after, STORE_ROWS_PER_COPY)
          const last = rows.at(-1)
          if (!last) return
          for (const row of rows) await keep(row)
          after = BigInt(last.id)
        }
      })
    } finally {
      await copy.close()
    }
  } finally {
    await source.close()
  }
}

/**
 * Moves the copy of the store of rolled-back changes that a key change wrote under the target key into place, once
 * the database file is under that key, and deletes the store's journal files first so that SQLite never applies a
 * journal written under the earlier key to the copy. Does nothing when the key change wrote no copy.
 *
 * @param files - The driver's file operations.
 * @param path - The database file.
 * @returns A promise that settles once the copy is in place.
 * @internal
 */
export async function moveLocalStoreCopy(files: DatabaseFileSystem, path: string): Promise<void> {
  const store = localRolledBackChangesPath(path)
  const copy = keyChangeFilePath(store)
  if (!(await files.exists(copy))) return
  for (const suffix of STORE_SIDE_FILE_SUFFIXES) await files.remove(`${store}${suffix}`)
  await files.rename(copy, store)
}
