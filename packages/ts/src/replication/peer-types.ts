import type { WriteConcern } from '../core/query-types.js'

/**
 * Describes a connected peer, as the transport records it.
 *
 * @public
 */
export interface NodeInfo {
  /**
   * Identifies the session under which the peer opened this group.
   *
   * @public
   */
  sessionLeaseId?: string
  /** Identifies the peer. */
  id: string
  /** Identifies the peer's replication group. */
  groupId?: string
  /** Records whether the peer is the primary or a replica. */
  role: 'primary' | 'replica'
  /** Holds the primary term that the peer reports. */
  primaryTerm?: bigint
  /** Holds the replication protocol version that the peer uses. */
  protocolVersion?: string
  /** Records whether the peer announces an encrypted database. A peer that announces nothing counts as plaintext. */
  encrypted: boolean
  /** Records whether the peer counts a position report that carries `historyTerm` only towards its restart proof. A peer that announces nothing can count such a report towards an admission. */
  historyTermReports?: boolean
  /** Holds the time, in milliseconds since the Unix epoch, at which the peer connected. */
  joinedAt: number
  /** Holds the time, in milliseconds since the Unix epoch, of the last message from the peer. The bundled transports set it only when the peer connects. */
  lastSeenAt: number
  /** Holds the highest change-log position that the peer acknowledges. The bundled transports set it to `0n` only when the peer connects, while {@link PeerState.lastAckedSeq} follows each acknowledgement. */
  lastAckedSeq: bigint
  /** Holds any other data that the transport attaches about the peer. */
  metadata?: Record<string, unknown>
}

/**
 * Confirms that a node applied one batch.
 *
 * @public
 */
export interface ReplicationAck {
  /** Identifies the batch that the node acknowledges. */
  batchId: string
  /** Holds the highest change-log position that the sender applied. */
  ackedSeq: bigint
  /** Identifies the node that sends the acknowledgement. */
  nodeId: string
  /** Identifies the sender's replication group. */
  groupId?: string
  /** Holds the primary term that the sender reports as current. */
  primaryTerm?: bigint
  /** Identifies, in coordinator mode, the request of the last full copy that the sender completed. */
  copyRequestId?: string
  /** Holds, on a position report that a replica sends before it reconciles its history, the term whose history the replica holds. */
  historyTerm?: bigint
  /** Identifies the durable page commit at the reported sequence. The field is empty on a position report from a voter whose file holds no completed copy. */
  commitId?: string
  /** Holds, on a page position report, the version of the group's state that the sender's database records. */
  commitVersion?: bigint
  /** Identifies the coordinator's store that assigns `commitVersion`. A sender sets both fields or neither of them. */
  commitStoreId?: string
  /** The index of the piece whose root the sender reads absent pages from, when the primary uploads the database of the sender. */
  storagePiece?: number
}

/**
 * Describes a write that a replica sends to the primary, because the replica cannot accept writes itself.
 *
 * @public
 */
export interface ForwardedTransaction {
  /** Lists the statements to execute, in order, each with its parameters. */
  statements: Array<{ sql: string; params?: Record<string, unknown> | unknown[] }>
  /** Identifies this forwarded request. */
  requestId: string
  /** Identifies the forwarding replica's replication group. */
  groupId?: string
  /** Holds the primary term that the replica reports as current. */
  primaryTerm?: bigint
  /** The write concern that the caller states, which the primary waits for before it replies; without one, the primary applies its default. */
  writeConcern?: WriteConcern
}

/**
 * Describes the result that the primary returns for a forwarded write.
 *
 * @public
 */
export interface ForwardedTransactionResult {
  /** Holds one result per statement, in the order that the primary executed them. */
  results: Array<{ changes: number; lastInsertRowId: number | string }>
  /** Holds the request ID that the primary generates for this execution, which differs from the ID in the forwarded request. */
  requestId: string
  /** Identifies the primary's replication group. */
  groupId?: string
  /** Holds the term under which the primary executed the write. */
  primaryTerm?: bigint
}

/**
 * Describes one batch that this node sent and that its peer has yet to acknowledge.
 *
 * @public
 */
export interface InFlightBatch {
  /** Identifies the batch. */
  batchId: string
  /** Holds the change-log position of the batch's first change. */
  fromSeq: bigint
  /** Holds the change-log position of the batch's last change. */
  toSeq: bigint
  /** Holds the time, in milliseconds since the Unix epoch, at which this node sent the batch. */
  sentAt: number
}

/**
 * Describes one peer's replication progress, as this node tracks it.
 *
 * @public
 */
export interface PeerState {
  /** Identifies the peer. */
  nodeId: string
  /** Holds the highest change-log position among the peer's acknowledgements. */
  lastAckedSeq: bigint
  /**
   * Holds the last sequence that the replica wrote into a transaction that has yet to commit.
   *
   * @public
   */
  stagedSeq?: bigint
  /**
   * Records the local time of the last receipt for an open replica transaction, in milliseconds since the Unix epoch.
   *
   * @public
   */
  stagedAtMs?: number
  /** Holds the change-log position up to which this node sends batches to the peer. A timeout or a failed send moves it back. */
  lastSentSeq: bigint
  /** Holds the highest hybrid logical clock stamp in any batch that this node has applied from the peer, and an empty string until the first such batch. */
  lastReceivedHlc: string
  /** Is true while the transport has an open connection to the peer. */
  connected: boolean
  /** Counts the batches that this node sent to the peer and that await acknowledgement. */
  pendingBatches: number
  /** Lists the batches that this node sent to the peer and that the peer has yet to acknowledge. */
  inFlightBatches: InFlightBatch[]
}
