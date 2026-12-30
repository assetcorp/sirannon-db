import type { ResolvedStorage } from '../core/storage/options.js'
import type { NativePages } from './native-pages.js'
import type { PageFetcher } from './page-fetcher.js'
import type { RootState } from './root-state.js'
import type { SharedStorage } from './shared-storage.js'
import type { StoreClient } from './store-client.js'

/**
 * The files and the store of the database that `DatabaseUploads` uploads.
 *
 * @internal
 */
export interface UploadParts {
  client: StoreClient
  /** Identifies this open of the files in every piece that it stores. */
  writerId: string
  native: NativePages
  state: RootState
  fetcher: PageFetcher
  shared: SharedStorage
  /** Returns the options of the database. */
  options: () => ResolvedStorage
  /** Called after each upload with its failure, or with `null` when it succeeds. */
  onSettled: (failure: unknown) => void
}
