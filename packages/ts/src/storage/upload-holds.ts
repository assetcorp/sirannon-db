import { randomBytes } from 'node:crypto'
import { StorageError } from '../core/storage/errors.js'
import type { StorageHold } from '../core/storage/types.js'
import type { PieceHold } from './format.js'
import type { RootState } from './root-state.js'

interface HoldRequest {
  expiresAt: number
  resolve: (hold: StorageHold) => void
  reject: (error: unknown) => void
}

/**
 * Keeps the pieces of chosen roots in the store until a caller releases them or their time passes. The newest root
 * records every hold, so a released one is in effect until a later root leaves it out.
 *
 * @internal
 */
export class UploadHolds {
  private released = new Set<string>()
  private readonly requests: HoldRequest[] = []

  /** @param state - The newest root of the database, which records the holds. */
  constructor(private readonly state: RootState) {}

  /** Whether the newest root records a hold that a caller releases, so that another root has to leave it out. */
  get hasChanges(): boolean {
    return this.state.root.holds.some(({ id }) => this.released.has(id))
  }

  /** The holds that the next root records. */
  get unexpired(): PieceHold[] {
    const now = Date.now()
    return this.state.root.holds.filter(({ id, expiresAt }) => expiresAt > now && !this.released.has(id))
  }

  /**
   * Asks the next upload for a hold on its root.
   *
   * @param expiresAt - The time at which the hold ends, in milliseconds since the epoch.
   * @returns The hold, once the store records it.
   */
  request(expiresAt: number): Promise<StorageHold> {
    return new Promise((resolve, reject) => this.requests.push({ expiresAt, resolve, reject }))
  }

  /**
   * Fails every request that no upload takes.
   *
   * @param error - The failure of the upload.
   */
  reject(error: unknown): void {
    for (const request of this.requests.splice(0)) request.reject(error)
  }

  /**
   * Ends a hold.
   *
   * @param holdId - The identifier of the hold.
   * @returns Whether the newest root records the hold.
   */
  release(holdId: string): boolean {
    const recorded = new Set(this.state.root.holds.map(({ id }) => id))
    this.released = new Set([...this.released].filter(id => recorded.has(id)))
    if (!recorded.has(holdId)) return false
    this.released.add(holdId)
    return true
  }

  /**
   * Records the requested holds on the newest root in one more root.
   *
   * @param upload - Uploads a root with the holds that it receives.
   */
  async record(upload: (holds: readonly PieceHold[]) => Promise<void>): Promise<void> {
    if (this.requests.length === 0) return
    const requests = this.requests.splice(0)
    const { root, rootPiece, table } = this.state
    const pieces = table
      .records()
      .filter(({ piece, liveBytes }) => liveBytes > 0 || piece === rootPiece)
      .map(({ piece, byteLength }) => ({ index: piece, byteLength }))
    const added = requests.map(({ expiresAt }) => ({ id: randomBytes(16).toString('hex'), rootPiece, expiresAt }))
    try {
      if (!root.complete) {
        throw new StorageError('The store holds no complete copy of the database yet', 'STORAGE_UNAVAILABLE')
      }
      await upload([...this.unexpired, ...added])
    } catch (err) {
      for (const { reject } of requests) reject(err)
      throw err
    }
    for (const [i, { resolve }] of requests.entries()) {
      const hold = added[i]
      if (hold) resolve({ id: hold.id, rootPiece, expiresAt: hold.expiresAt, pieces: [...pieces] })
    }
  }
}
