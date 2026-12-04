import { EventEmitter } from 'node:events'

/**
 * Tracks the local and applied replication positions of this node.
 * @public
 */
export class ReplicationProgress extends EventEmitter {
  /** @internal */
  lastSentSeq = 0n
  /** @internal */
  lastLocalSeq = 0n
  /** @internal */
  highestSourceSeqSeen = 0n
  /** @internal */
  readonly appliedSeqByPeer = new Map<string, bigint>()

  /**
   * Returns the highest position in this node's local change log.
   *
   * @returns That position, which a caller can wait for a replica to reach.
   */
  getCurrentSeq(): bigint {
    return this.lastLocalSeq
  }

  /**
   * Returns the highest applied position from one peer's change log.
   *
   * @param peerId - The peer's node ID.
   * @returns That position, or `0n` before this node applies any change from that peer.
   */
  getAppliedSeq(peerId: string): bigint {
    return this.appliedSeqByPeer.get(peerId) ?? 0n
  }
}
