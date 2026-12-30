import type { Lease, Namespace } from 'etcd3'
import { CoordinatorError } from '../errors.js'
import { parseLease, type SerializedLease, type SerializedNodeSession, serializeLease } from './etcd-codec.js'
import { cloneMetadata } from './group-rules.js'
import type { CoordinatorLease } from './types.js'

export async function readLeaseAt(namespace: Namespace, key: string): Promise<CoordinatorLease | null> {
  const value = await namespace.get(key).string()
  return value ? parseLease(value) : null
}

export interface LocalLeaseEntry {
  lease: Lease
  leaseId: string
  key: string
  ttlMs: number
  ttlSeconds: number
  kind: 'controller' | 'node-session'
  clusterId: string
  holderId: string
  storeId?: string
  metadata?: Record<string, unknown>
  nodeSession?: Omit<SerializedNodeSession, 'lease'>
  renewedAtMs: number
  revision: string
}

function storedValue({ leaseId, kind, clusterId, holderId, ttlMs, renewedAtMs, ...entry }: LocalLeaseEntry): string {
  const lease: SerializedLease = {
    id: leaseId,
    kind,
    clusterId,
    holderId,
    ttlMs,
    grantedAtMs: renewedAtMs,
    expiresAtMs: renewedAtMs + ttlMs,
    metadata: cloneMetadata(entry.metadata),
  }
  return kind === 'node-session' && entry.nodeSession
    ? JSON.stringify({ ...entry.nodeSession, lease })
    : serializeLease(lease)
}

/**
 * Writes the current content of a lease's entry to its key. The write succeeds only while etcd holds the revision that
 * the entry records, and the function writes the entry again after another write of this coordinator changes the key.
 * When two calls overlap, etcd therefore keeps the entry as it is at the later write.
 *
 * @param namespace - The etcd namespace that holds the coordinator's keys.
 * @param entry - The lease's entry, whose revision the function updates.
 * @returns True once etcd stores the content, and false when the key does not refer to the lease.
 * @throws An error from the etcd client when etcd gives no answer.
 * @internal
 */
export async function storeLeaseEntry(namespace: Namespace, entry: LocalLeaseEntry): Promise<boolean> {
  const { key, leaseId } = entry
  for (;;) {
    const result = await namespace
      .if(key, 'Mod', '==', entry.revision)
      .and(key, 'Lease', '==', leaseId)
      .then(namespace.put(key).value(storedValue(entry)).ignoreLease())
      .else(namespace.get(key))
      .commit()
    if (result.succeeded) {
      entry.revision = result.header.revision
      return true
    }
    const stored = result.responses[0]?.response_range?.kvs[0]
    if (stored?.lease !== leaseId) return false
    entry.revision = stored.mod_revision
  }
}

export async function revokeLeaseQuietly(lease: Lease): Promise<void> {
  try {
    await lease.revoke()
  } catch {
    lease.release()
  }
}

export class EtcdLeaseRegistry {
  private readonly entries = new Map<string, LocalLeaseEntry>()

  constructor(private readonly onLeaseLost: ((error: Error) => void) | undefined) {}

  get(leaseId: string): LocalLeaseEntry | undefined {
    return this.entries.get(leaseId)
  }

  async refreshControllerSession(
    clusterId: string,
    nodeId: string,
    sessionId: string,
    controllerId: string,
  ): Promise<void> {
    const session = this.entries.get(sessionId)
    const controller = this.entries.get(controllerId)
    if (
      session?.kind !== 'node-session' ||
      session.clusterId !== clusterId ||
      session.holderId !== nodeId ||
      controller?.kind !== 'controller' ||
      controller.clusterId !== clusterId ||
      controller.metadata?.nodeId !== nodeId ||
      controller.ttlSeconds >= session.ttlSeconds
    )
      return
    const reply = await session.lease.keepaliveOnce({ deadline: Date.now() + controller.ttlMs })
    if (reply.ID === sessionId && this.entries.get(sessionId) === session && !session.lease.revoked())
      session.lease.emit('keepaliveSucceeded', reply)
  }

  forget(leaseId: string): void {
    this.entries.delete(leaseId)
  }

  leaseIdsForKey(key: string): string[] {
    const matches: string[] = []
    for (const [leaseId, entry] of this.entries) {
      if (entry.key === key) matches.push(leaseId)
    }
    return matches
  }

  track(lease: Lease, entry: Omit<LocalLeaseEntry, 'lease'>): void {
    this.entries.set(entry.leaseId, { ...entry, lease })
    lease.on('lost', err => {
      this.entries.delete(entry.leaseId)
      this.onLeaseLost?.(err instanceof Error ? err : new CoordinatorError(String(err)))
    })
  }

  async discardSuperseded(key: string, keepLeaseId: string): Promise<void> {
    const superseded: LocalLeaseEntry[] = []
    for (const [leaseId, entry] of this.entries) {
      if (entry.key === key && leaseId !== keepLeaseId) {
        this.entries.delete(leaseId)
        superseded.push(entry)
      }
    }
    await Promise.allSettled(superseded.map(entry => revokeLeaseQuietly(entry.lease)))
  }

  async revokeAll(): Promise<void> {
    const revokes: Promise<void>[] = []
    for (const entry of this.entries.values()) {
      revokes.push(revokeLeaseQuietly(entry.lease))
    }
    this.entries.clear()
    await Promise.allSettled(revokes)
  }
}
