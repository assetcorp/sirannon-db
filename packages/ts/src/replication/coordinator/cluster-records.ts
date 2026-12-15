import { parseGroupState, parseLease, parseNodeSession } from './etcd-codec.js'
import type { CoordinatorLease, CoordinatorNodeSession, ReplicationGroupState } from './types.js'

export class ClusterRecords {
  readonly groups = new Map<string, ReplicationGroupState>()
  readonly sessions = new Map<string, CoordinatorNodeSession>()
  readonly drains = new Set<string>()
  readonly stopping = new Set<string>()
  controller: CoordinatorLease | null = null
  private listedSessionsAt = 0n

  constructor(
    readonly storeId: string,
    public revision: bigint,
  ) {}

  refreshSessions(listed: ClusterRecords): void {
    if (listed.storeId !== this.storeId || listed.revision < this.revision || listed.revision <= this.listedSessionsAt)
      return
    this.sessions.clear()
    for (const [id, session] of listed.sessions) this.sessions.set(id, session)
    this.listedSessionsAt = listed.revision
  }

  update(key: string, raw: string | null, revision: bigint): string | undefined {
    if (revision > this.revision) this.revision = revision
    if (key === 'controller') {
      this.controller = raw === null ? null : parseLease(raw)
      return
    }
    const slash = key.indexOf('/')
    if (slash < 0) return
    const id = decodeURIComponent(key.slice(slash + 1))
    switch (key.slice(0, slash)) {
      case 'groups':
        if (raw === null) this.groups.delete(id)
        else this.groups.set(id, parseGroupState(raw, { version: revision, storeId: this.storeId }))
        return id
      case 'nodes':
        if (revision <= this.listedSessionsAt) break
        if (raw === null) this.sessions.delete(id)
        else this.sessions.set(id, parseNodeSession(raw))
        break
      case 'maintenance':
        if (raw === null) this.drains.delete(id)
        else this.drains.add(id)
        break
      case 'stopping':
        if (raw === null) this.stopping.delete(id)
        else this.stopping.add(id)
    }
  }

  effective(state: ReplicationGroupState): ReplicationGroupState {
    return {
      ...state,
      observedRevision: state.version > this.revision ? state.version : this.revision,
      inSyncNodeIds: state.inSyncNodeIds.filter(id => {
        const session = this.sessions.get(id)
        return session !== undefined && session.lease.id === state.inSyncSessionLeases?.[id]
      }),
      drainingNodeIds: [
        ...new Set([...state.drainingNodeIds, ...state.votingDataBearingNodeIds.filter(id => this.drains.has(id))]),
      ],
    }
  }
}
