import type { PeerState } from './types.js'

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
