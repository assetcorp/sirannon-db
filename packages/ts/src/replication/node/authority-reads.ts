import { type EtcdClusterStore, GROUPS_PER_AUTHORITY_READ } from '../coordinator/etcd-cluster-store.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { AuthorityError } from '../errors.js'

type Answer = ReplicationGroupState | null
interface Waiter {
  resolve: (value: Answer) => void
  reject: (error: unknown) => void
}

export class AuthorityReads {
  private readonly waiting = new Map<string, Waiter[]>()
  private scheduled = false

  constructor(
    private readonly store: Pick<EtcdClusterStore, 'readAuthority'>,
    private readonly nodeId: string,
    private readonly lease: () => string | null,
    private readonly holdsSessionIn: (storeId: string) => boolean,
  ) {}

  read(groupId: string): Promise<Answer> {
    return new Promise((resolve, reject) => {
      const waiters = this.waiting.get(groupId)
      if (waiters) waiters.push({ resolve, reject })
      else this.waiting.set(groupId, [{ resolve, reject }])
      if (this.scheduled) return
      this.scheduled = true
      queueMicrotask(() => void this.flush())
    })
  }

  private async flush(): Promise<void> {
    while (this.waiting.size > 0) {
      const batch = new Map<string, Waiter[]>()
      for (const [id, waiters] of this.waiting) {
        this.waiting.delete(id)
        batch.set(id, waiters)
        if (batch.size === GROUPS_PER_AUTHORITY_READ) break
      }
      try {
        const lease = this.lease()
        if (!lease) throw new AuthorityError('This node has no live session', 'AUTHORITY_LOST')
        const { storeId, states } = await this.store.readAuthority([...batch.keys()], this.nodeId, lease)
        if (this.lease() !== lease)
          throw new AuthorityError('The node session changed during an authority read', 'AUTHORITY_LOST')
        if (!this.holdsSessionIn(storeId))
          throw new AuthorityError(
            'The coordinator answers from another store, so this node must register a new session there',
            'AUTHORITY_LOST',
          )
        for (const [id, waiters] of batch) for (const waiter of waiters) waiter.resolve(states.get(id) ?? null)
      } catch (error) {
        for (const waiters of batch.values()) for (const waiter of waiters) waiter.reject(error)
      }
    }
    this.scheduled = false
  }
}
