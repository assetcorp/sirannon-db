import { GROUPS_PER_AUTHORITY_READ } from '../coordinator/etcd-cluster-store.js'
import type { ReplicationEngine } from '../engine/engine.js'
import { applyCoordinatorRestartRules } from '../engine/local-membership.js'
import { beginRestartProof } from '../engine/restart-proof.js'
import type { AuthorityReads } from './authority-reads.js'

interface HeldSession {
  readonly lease: string | null
  readonly liveLease: string | null
}

export class SessionProofs {
  private readonly pending = new Set<string>()
  private readonly failed = new Set<string>()
  private readonly proving = new Map<string, Promise<void>>()
  private stopped = false

  constructor(
    private readonly nodeId: string,
    private readonly authority: AuthorityReads,
    private readonly session: HeldSession,
    private readonly engineOf: (groupId: string) => ReplicationEngine | undefined,
    private readonly report: (error: unknown) => void,
  ) {}

  add(groupId: string): void {
    this.pending.add(groupId)
  }

  forget(groupId: string): void {
    this.pending.delete(groupId)
    this.failed.delete(groupId)
  }

  clear(): void {
    this.pending.clear()
    this.failed.clear()
  }

  owes(groupId: string): boolean {
    return this.pending.has(groupId) || this.proving.has(groupId) || this.failed.has(groupId)
  }

  retry(): void {
    for (const id of this.failed) this.pending.add(id)
    this.failed.clear()
    this.resume()
  }

  resume(): void {
    const lease = this.session.liveLease
    if (!lease || this.stopped) return
    for (const id of this.pending) {
      if (this.proving.size >= GROUPS_PER_AUTHORITY_READ) break
      if (this.proving.has(id)) continue
      this.pending.delete(id)
      const engine = this.engineOf(id)
      if (engine) this.proving.set(id, this.prove(id, engine, lease))
    }
  }

  async stop(): Promise<void> {
    this.stopped = true
    await Promise.allSettled(this.proving.values())
  }

  private async prove(id: string, engine: ReplicationEngine, lease: string): Promise<void> {
    const current = () => !this.stopped && this.session.liveLease === lease && this.engineOf(id) === engine
    const awaitSessionView = () => {
      if (!this.stopped && this.session.lease === lease && this.engineOf(id) === engine) this.pending.add(id)
    }
    try {
      const state = await this.authority.read(id)
      if (!current()) return awaitSessionView()
      if (!state || state.inSyncSessionLeases?.[this.nodeId] === lease) return
      const next = await applyCoordinatorRestartRules(engine, state)
      if (!current()) return awaitSessionView()
      await beginRestartProof(engine, next)
    } catch (error) {
      if (!current()) return awaitSessionView()
      this.failed.add(id)
      this.report(error)
    } finally {
      this.proving.delete(id)
      if (this.pending.size) this.resume()
    }
  }
}
