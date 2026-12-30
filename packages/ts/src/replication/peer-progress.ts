import type { InFlightBatch, PeerState } from './types.js'

const expiredBatches = new WeakMap<PeerState, Map<string, InFlightBatch>>()

export function sentBatch(peer: PeerState, batchId: string): InFlightBatch | undefined {
  return peer.inFlightBatches.find(batch => batch.batchId === batchId) ?? expiredBatches.get(peer)?.get(batchId)
}

export function acknowledgeBatch(peer: PeerState, committed: bigint, batchId?: string): void {
  const receipt = batchId ? sentBatch(peer, batchId) : undefined
  if (receipt && receipt.toSeq > committed && receipt.toSeq > (peer.stagedSeq ?? 0n)) {
    peer.stagedSeq = receipt.toSeq
    peer.stagedAtMs = Date.now()
  }
  if (committed > peer.lastAckedSeq || receipt) {
    if (committed > peer.lastAckedSeq) peer.lastAckedSeq = committed
    peer.inFlightBatches = peer.inFlightBatches.filter(batch => batch !== receipt && batch.toSeq > committed)
    peer.pendingBatches = peer.inFlightBatches.length
  }
  if (receipt && receipt.toSeq > peer.lastSentSeq) peer.lastSentSeq = receipt.toSeq
  const expired = expiredBatches.get(peer)
  const held = receipt && receipt.toSeq > committed ? receipt.toSeq : committed
  for (const [id, batch] of expired ?? []) if (batch.toSeq <= held) expired?.delete(id)
}

export function expireBatches(peer: PeerState, nowMs: number, timeoutMs: number): boolean {
  const timedOut = peer.inFlightBatches.filter(batch => nowMs - batch.sentAt >= timeoutMs)
  if (timedOut.length === 0) return false

  const expired = expiredBatches.get(peer) ?? new Map<string, InFlightBatch>()
  expiredBatches.set(peer, expired)
  let earliestFromSeq = timedOut[0].fromSeq
  for (const batch of timedOut) {
    if (batch.fromSeq < earliestFromSeq) earliestFromSeq = batch.fromSeq
    expired.set(batch.batchId, batch)
  }

  peer.inFlightBatches = peer.inFlightBatches.filter(batch => nowMs - batch.sentAt < timeoutMs)
  peer.pendingBatches = Math.max(0, peer.pendingBatches - timedOut.length)

  const resetTarget = earliestFromSeq > 0n ? earliestFromSeq - 1n : 0n
  if (peer.lastSentSeq > resetTarget) peer.lastSentSeq = resetTarget
  return true
}

export function restartFrom(peer: PeerState, ackedSeq: bigint, sentSeq: bigint): void {
  expiredBatches.delete(peer)
  peer.lastAckedSeq = ackedSeq
  peer.stagedSeq = undefined
  peer.stagedAtMs = undefined
  peer.lastSentSeq = sentSeq
  peer.inFlightBatches = []
  peer.pendingBatches = 0
}
