import type { Sirannon } from '../core/sirannon.js'
import type { DatabaseOptions } from '../core/types.js'
import type { ReplicationGroupConfig, ReplicationNode } from './node.js'

/** Describes the local file and replication settings for one registered group.
 * @public
 */
export interface PooledGroup {
  /** The path of the file that this voter holds for the group. */
  path: string
  /** The settings that the registry applies each time it opens the file. */
  options?: DatabaseOptions
  /** The role and membership to request when the group first opens. */
  replication: Omit<ReplicationGroupConfig, 'groupId'>
}

/** Sets the limit on active groups and supplies their local configuration.
 * @public
 */
export interface ReplicationPoolOptions {
  /** The node that hosts the pool. */
  node: ReplicationNode
  /** The registry that opens the files for this pool. */
  registry: Sirannon
  /** The most groups that may open, serve requests, or close at once. */
  maxOpen: number
  /** The idle time in milliseconds before the pool closes a group. A full pool can close an idle group earlier. */
  idleTimeoutMs: number
  /** Returns a registered group's settings or undefined for an unknown identifier. Accept only identifiers in your catalogue. */
  resolve: (groupId: string) => PooledGroup | undefined | Promise<PooledGroup | undefined>
  /** Limits how many places a returning voter may use to recover groups before their next request. Defaults to zero. */
  maxRecovering?: number
}
