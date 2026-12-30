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
 * Keeps the pieces of chosen roots in the store until a caller releases them or their time passes.
 *
 * @internal
 */
export class UploadHolds {
  private held: PieceHold[]
  private changed = false
  private readonly requests: HoldRequest[] = []

  /** @param state - The newest root of the database, which records the holds. */
  constructor(private readonly state: RootState) {
    this.held = [...state.root.holds]
  }

  /** Whether the next root has to record a released hold. */
  get hasChanges(): boolean {
    return this.changed
  }

  /** The holds whose time has yet to pass. */
  get unexpired(): PieceHold[] {
    const now = Date.now()
    return this.held.filter(({ expiresAt }) => expiresAt > now)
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
   * @returns Whether the hold exists.
   */
  release(holdId: string): boolean {
    const kept = this.held.filter(({ id }) => id !== holdId)
    if (kept.length === this.held.length) return false
    this.held = kept
    this.changed = true
    return true
  }

  /** Takes the holds of the newest root, after this node takes over the uploads of another one. */
  reload(): void {
    this.held = [...this.state.root.holds]
    this.changed = false
  }

  /** Notes that the newest root in the store records every change of the holds. */
  noteRecorded(): void {
    this.changed = false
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
      const holds = [...this.unexpired, ...added]
      await upload(holds)
      this.held = holds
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
