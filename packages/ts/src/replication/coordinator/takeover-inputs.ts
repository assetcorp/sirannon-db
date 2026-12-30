/**
 * Holds one voter's report of the newest history transaction in its change log, which the voter records while its
 * group has no in-sync voter and no primary that can serve, so that another voter can prove that it holds every
 * acknowledged write before the coordinator admits it.
 *
 * @public
 */
export interface RecordedHistoryTail {
  /** Holds the session lease under which the voter recorded the report. */
  sessionLeaseId: string
  /** Holds the group's primary term when the voter recorded the report. */
  primaryTerm: bigint
  /** Holds the timestamp of the voter's newest history transaction, and is absent when its change log holds none. */
  hlc?: string
  /** Holds the ID of the voter's newest history transaction, and is absent when its change log holds none. */
  txId?: string
  /**
   * Holds the installed commit and its sequence in a group that copies pages. From feature level 7, it also holds the
   * version of the group's state that the voter's database records and the ID of the store that assigns that version,
   * where the database records them. It is absent from that level when the voter's file holds no completed copy.
   */
  pagePosition?: { commitId: string; sequence: string; commitVersion?: string; commitStoreId?: string }
}

/**
 * Describes one voter's report of the newest history transaction in its change log.
 *
 * @public
 */
export interface RecordHistoryTailInput {
  /** Identifies the cluster that contains the group. */
  clusterId: string
  /** Identifies the group. */
  groupId: string
  /** Identifies the voter that reports. */
  nodeId: string
  /** Holds the voter's live session lease, which the coordinator records with the report. */
  sessionLeaseId: string
  /** Holds the voter's newest history transaction, or is absent when its change log holds none. */
  historyTail?: { hlc: string; txId: string }
  /**
   * Reports the installed commit and its sequence, including zero for an empty log. A voter adds the version of the
   * group's state that its database records and the ID of the store that assigns that version, and it sets both of those
   * fields or neither. From feature level 7, a voter whose file holds no completed copy omits the position.
   */
  pagePosition?: RecordedHistoryTail['pagePosition']
}

/**
 * Describes a voter that asks to join the in-sync set of a group that has no in-sync voter and no primary that can
 * serve, because its change log holds the newest history transaction that each of `confirmedNodeIds` recorded.
 *
 * @public
 */
export interface AdmitTakeoverCandidateInput {
  /** Identifies the cluster that contains the group. */
  clusterId: string
  /** Identifies the group. */
  groupId: string
  /** Identifies the voter that asks to join the in-sync set. */
  nodeId: string
  /** Holds the voter's live session lease, which the coordinator records as the voter's in-sync binding. */
  sessionLeaseId: string
  /** Lists the other voters whose recorded history transaction the candidate's change log holds. */
  confirmedNodeIds: string[]
  /**
   * Reports whether the candidate's history includes the group's durability commit, in a group that copies pages. The
   * coordinator treats a candidate that omits the field from feature level 7 as one that lacks the commit.
   */
  holdsDurabilityCommit?: boolean
  /** Holds the version of the group state that the candidate read. The coordinator changes nothing once the group has changed. */
  expectedVersion: bigint
}
