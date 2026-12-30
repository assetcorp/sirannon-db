import { EncryptionKeyring } from '../encryption/keyring.js'
import { StorageError } from '../storage/errors.js'
import { StorageRegistry } from '../storage/registry.js'
import type { StorageOptions } from '../storage/types.js'
import { fetchStoredFile, listStoredFilePieces } from './restore-fetch.js'
import { rebuiltDatabaseOpener } from './restore-keyed.js'
import type { BackupRestoreOptions } from './restore-options.js'
import type { RebuildTarget } from './restore-target.js'

/**
 * Builds a database in an object store, while the disk holds only the pages in use.
 *
 * @param options - The driver, the path, and the key.
 * @param storage - The object store and the name of the database in it.
 * @param copyBytes - The length of the full copy at the start of the chain.
 * @returns The target.
 * @throws A `StorageError` with `INVALID_STORAGE` when the storage options have no name, and with `STORAGE_CONFLICT`
 * when the store holds a database under that name and the options leave out `replaceExisting`.
 * @internal
 */
export async function storedRebuildTarget(
  options: Pick<BackupRestoreOptions, 'driver' | 'destPath' | 'encryption' | 'replaceExisting'>,
  storage: StorageOptions,
  copyBytes: number,
): Promise<RebuildTarget> {
  const { driver, destPath, encryption } = options
  if (storage.name === undefined) {
    throw new StorageError('A restore into an object store needs storage.name', 'INVALID_STORAGE')
  }
  const registry = new StorageRegistry(driver)
  const keyring = new EncryptionKeyring(encryption?.key ?? null)
  try {
    const engine = await registry.get()
    const restore = await engine.startRestore({
      id: storage.name,
      path: destPath,
      options: storage,
      driver,
      ...(encryption === undefined ? {} : { encryptionKey: () => keyring.freshKeyBytes() }),
      copyBytes,
      replacesExisting: options.replaceExisting === true,
    })
    return {
      path: restore.path,
      openRebuilt: path => rebuiltDatabaseOpener(restore.driver, encryption)(path),
      async takeFullCopy(destination, base, onPiece) {
        const pieces = await listStoredFilePieces(destination, base)
        let piecesRead = 0
        let bytesRead = 0
        await fetchStoredFile(destination, base, pieces, async (_index, bytes) => {
          await restore.addToCopy(bytes)
          piecesRead++
          bytesRead += bytes.byteLength
          onPiece(piecesRead, bytesRead)
        })
        await restore.finishCopy()
      },
      install: () => restore.publish(),
      async discard(failure) {
        const cause = restore.failure ?? failure
        await restore.discard()
        return cause
      },
      close: () => registry.close(),
    }
  } catch (err) {
    await registry.close()
    throw err
  }
}
