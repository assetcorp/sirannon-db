import { isGroupMember } from '../coordinator/group-rules.js'
import type { ReplicationPoolOptions } from '../replication-pool.js'
import type { NodeSession } from './node-session.js'

const GROUPS_PER_SWEEP = 512
const RETRY_INTERVAL_MS = 60_000

export class GroupRecovery {
  readonly active = new Set<string>()
  private lease?: string
  private pending?: IterableIterator<string>
  private retryAt = 0

  fill(
    session: NodeSession | undefined,
    options: ReplicationPoolOptions,
    size: () => number,
    open: (id: string) => void,
  ): void {
    const limit = options.maxRecovering
    const lease = session?.liveLease
    if (!limit || !lease || !session?.records) return
    const { groups } = session.records
    if (lease !== this.lease || (!this.pending && performance.now() >= this.retryAt)) {
      this.lease = lease
      this.pending = Array.from(groups.keys()).values()
    }
    const nodeId = options.node.options.nodeId
    for (
      let scanned = 0;
      this.pending && scanned < GROUPS_PER_SWEEP && this.active.size < limit && size() < options.maxOpen;
      scanned++
    ) {
      const next = this.pending.next()
      if (next.done) {
        this.pending = undefined
        this.retryAt = performance.now() + RETRY_INTERVAL_MS
        return
      }
      const group = groups.get(next.value)
      if (
        !group ||
        group.retiredToClusterId !== undefined ||
        !isGroupMember(group, nodeId) ||
        group.faultedNodeIds.includes(nodeId) ||
        group.drainingNodeIds.includes(nodeId) ||
        (group.inSyncNodeIds.includes(nodeId) && group.inSyncSessionLeases?.[nodeId] === lease)
      )
        continue
      open(next.value)
    }
  }

  clear(): void {
    this.pending = undefined
    this.active.clear()
  }
}
