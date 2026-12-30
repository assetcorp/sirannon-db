import type { SQLiteConnection } from '../core/driver/types.js'
import { StorageError } from '../core/storage/errors.js'
import type { GroupRoot } from '../core/storage/group.js'
import type { StoredRoot } from './format.js'
import type { RootState } from './root-state.js'

/**
 * A root whose pieces stay in the store while an operation of this process reads them.
 *
 * @internal
 */
export interface PinnedRoot {
  readonly root: StoredRoot
  /** Where the store holds the root. */
  readonly position: GroupRoot
  /** Lets a later upload delete the pieces that no newer root uses. */
  release(): void
}

/**
 * Receives the writer at the commit that a root describes. The call holds the writer, so no write commits during it. A
 * later try of the same upload calls the function again at a newer commit.
 *
 * @internal
 */
export type CommitListener = (writer: SQLiteConnection) => Promise<void>

interface PinRequest {
  atCommit: CommitListener
  resolve: (pinned: PinnedRoot) => void
  reject: (error: unknown) => void
}

/**
 * Pins the roots that a key change, a compaction, or a backup reads.
 *
 * @internal
 */
export class RootPins {
  private readonly requests: PinRequest[] = []
  private taken: PinRequest[] = []
  private readonly pinned = new Map<object, number>()

  /** The pieces that hold the pinned roots. */
  get pieces(): number[] {
    return [...this.pinned.values()]
  }

  /** Whether the upload under way pins its root. */
  get isPinning(): boolean {
    return this.taken.length > 0
  }

  /** Calls every function that waits for the commit of the upload under way. */
  readonly noteCommit: CommitListener = async writer => {
    for (const { atCommit } of this.taken) await atCommit(writer)
  }

  /**
   * Asks the next upload to pin its root.
   *
   * @param atCommit - Receives the writer at the commit of that root.
   * @returns The root, once the store holds it.
   */
  request(atCommit: CommitListener): Promise<PinnedRoot> {
    return new Promise((resolve, reject) => this.requests.push({ atCommit, resolve, reject }))
  }

  /** Makes the upload under way serve every request. */
  take(): void {
    this.taken = this.requests.splice(0)
  }

  /**
   * Pins the newest root for the requests of the upload that ends.
   *
   * @param state - The newest root of the database.
   */
  settle(state: RootState): void {
    if (!state.root.complete) {
      this.reject(new StorageError('The store holds no complete copy of the database yet', 'STORAGE_UNAVAILABLE'))
      return
    }
    for (const { resolve } of this.taken.splice(0)) resolve(this.pin(state))
  }

  /**
   * Pins the newest root at once.
   *
   * @param state - The newest root of the database.
   * @returns The root, which the caller releases.
   */
  pin({ root, rootPiece, position }: RootState): PinnedRoot {
    const key = {}
    this.pinned.set(key, rootPiece)
    return { root, position, release: () => void this.pinned.delete(key) }
  }

  /**
   * Fails the requests of an upload that fails, and the ones that no upload takes.
   *
   * @param error - The failure of the upload.
   */
  reject(error: unknown): void {
    for (const { reject } of [...this.taken.splice(0), ...this.requests.splice(0)]) reject(error)
  }
}
