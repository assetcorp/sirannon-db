import { randomBytes } from 'node:crypto'
import type { PieceHold } from './format.js'

const CLAIM_KEPT_MS = 10 * 60_000
const PROOF_LASTS_MS = 5 * 60_000

/**
 * Returns a hold that keeps the piece with which a node takes over a database. An earlier writer finds that piece at the
 * next index that it writes to, which stops its uploads.
 *
 * @param piece - The index of the piece.
 * @returns The hold, which ends after 10 minutes.
 * @internal
 */
export function claimHold(piece: number): PieceHold {
  return { id: randomBytes(16).toString('hex'), rootPiece: piece, expiresAt: Date.now() + CLAIM_KEPT_MS }
}

interface Instant {
  steady: number
  wall: number
}

function instant(): Instant {
  return { steady: performance.now(), wall: Date.now() }
}

/**
 * Tells a writer how long ago it confirms that no other writer has a later piece. A {@link claimHold} lasts longer than
 * this confirmation, so a writer that uploads within that time finds the piece of a node that takes over.
 *
 * @internal
 */
export class WriterProof {
  private provenAt: Instant | null = null
  private uploadStartsAt = instant()

  /** Notes the start of an upload or of a listing of the store. */
  start(): void {
    this.uploadStartsAt = instant()
  }

  /** Records that no other writer has a later piece at the last {@link WriterProof.start}. */
  confirm(): void {
    this.provenAt = this.uploadStartsAt
  }

  /** Whether the last confirmation is recent enough for the store to hold the piece of every node that takes over. */
  get lasts(): boolean {
    if (this.provenAt === null) return false
    const now = instant()
    return Math.max(now.steady - this.provenAt.steady, Math.abs(now.wall - this.provenAt.wall)) < PROOF_LASTS_MS
  }
}
