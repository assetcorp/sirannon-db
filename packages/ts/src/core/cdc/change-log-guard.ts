import type { SQLiteConnection } from '../driver/types.js'
import type { RecordedChange } from '../system-catalog/index.js'

/**
 * Says which changes the other nodes of a database need, and records what they need to know about the changes that
 * pruning deletes.
 *
 * @internal
 */
export interface ChangeLogGuard {
  /** The ID that this node stamps on its changes, or `null` when the database itself records the ID. */
  readonly nodeId: string | null
  /**
   * Returns the highest sequence that pruning can delete without taking a change from another node.
   *
   * @param tx - The connection of the transaction that deletes the changes.
   * @param newestExpired - The newest change that has passed the retention window.
   * @returns That sequence, or `null` when no other node needs a change kept.
   */
  boundary(tx: SQLiteConnection, newestExpired: RecordedChange): Promise<bigint | null>
  /**
   * Records what other nodes need to know about the changes that the transaction is about to delete.
   *
   * @param tx - The connection of the transaction that deletes the changes.
   * @param through - The highest sequence that the transaction deletes.
   */
  beforeDelete(tx: SQLiteConnection, through: bigint): Promise<void>
}

/**
 * Guards the change log of a database whose replication engine is registered.
 *
 * @internal
 */
export interface ReplicatedChangeLog extends ChangeLogGuard {
  readonly nodeId: string
  /** Returns `true` while this node can say which changes the other nodes need. */
  ready(): boolean
  /**
   * Returns `true` while this node can write one version for each row of its database, and `false` while its group
   * replicates pages to a member that can belong to an earlier release, or while another node writes the pages.
   */
  keepsRowVersions(): boolean
  /**
   * Opens a transaction on the engine's separate writer connection. An engine that writes through the database's
   * writer leaves this out.
   */
  write?: <T>(work: (tx: SQLiteConnection) => Promise<T>) => Promise<T>
}
