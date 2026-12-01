import type { PeerState } from './types.js'

/** Frees the send window for a received batch and records the last committed sequence.
 * @param peer - The state of the peer on the current connection.
 * @param committed - The sequence that the replica committed.
 * @param batchId - The batch for which the replica sent a receipt.
 * @internal
 */
export function acknowledgeBatch(peer: PeerState, committed: bigint, batchId?: string): void {
  const receipt = batchId ? peer.inFlightBatches.find(batch => batch.batchId === batchId) : undefined
  if (receipt && receipt.toSeq > committed && receipt.toSeq > (peer.stagedSeq ?? 0n)) {
    peer.stagedSeq = receipt.toSeq
    peer.stagedAtMs = Date.now()
  }
  if (committed > peer.lastAckedSeq || receipt) {
    if (committed > peer.lastAckedSeq) peer.lastAckedSeq = committed
    peer.inFlightBatches = peer.inFlightBatches.filter(batch => batch !== receipt && batch.toSeq > committed)
    peer.pendingBatches = peer.inFlightBatches.length
  }
}
