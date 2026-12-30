import type { ResolvedStorage } from '../core/storage/options.js'
import type { FileReplacementParts } from './file-replacement.js'
import type { NativePagesConstructor } from './native-pages.js'
import type { StoredFiles } from './open-stored.js'
import type { SharedStorage } from './shared-storage.js'
import type { StoreClient } from './store-client.js'

/**
 * What `StoredFile` needs from the engine that opens it.
 *
 * @internal
 */
export interface StoredFileParts extends StoredFiles {
  id: string
  path: string
  client: StoreClient
  /** Identifies this open of the files in every piece that it stores. */
  writerId: string
  shared: SharedStorage
  options: ResolvedStorage
  Native: NativePagesConstructor
  /** Performs an operation while no other caller opens the database or clears its cache. */
  inTurn: (operation: () => Promise<void>) => Promise<void>
  /** Called once the files are closed, with the bytes of the database that stay on disk. */
  onReleased: (bytesOnDisk: number) => void
}

/**
 * What one open of a database gives to `StoredFile`.
 *
 * @internal
 */
export interface StoredFileUse extends Pick<FileReplacementParts, 'base' | 'startHost' | 'encryptionKey'> {
  options: ResolvedStorage
  /** Whether a replication group chooses the node that uploads the database. */
  waitsForGroup: boolean
  /** Moves the copies of the other files that are under the key of a replacement. */
  moveStoreCopy: () => Promise<void>
}
