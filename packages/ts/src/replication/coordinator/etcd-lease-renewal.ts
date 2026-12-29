import type { Namespace } from 'etcd3'
import { CoordinatorError } from '../errors.js'
import { type SerializedLease, serializeLease } from './etcd-codec.js'
import type { EtcdLeaseRegistry } from './etcd-lease-registry.js'
import { loadEtcd3Module } from './etcd-loader.js'
import { cloneMetadata } from './group-rules.js'

/**
 * Returns true once etcd extends a lease that this coordinator granted and its key still refers to that lease, and
 * false when the lease has expired or this coordinator never granted it.
 *
 * @param leases - The coordinator's registry of granted leases.
 * @param namespace - Returns the coordinator's etcd namespace once it connects.
 * @param leaseId - The lease to extend.
 * @param ttlMs - The lease length to record.
 * @returns Whether the lease stays live.
 * @throws CoordinatorError when etcd gives no answer to the renewal.
 *
 * @internal
 */
export async function renewEtcdLease(
  leases: EtcdLeaseRegistry,
  namespace: () => Promise<Namespace>,
  leaseId: string,
  ttlMs: number,
): Promise<boolean> {
  const entry = leases.get(leaseId)
  if (!entry) return false
  try {
    await entry.lease.keepaliveOnce()
  } catch (err: unknown) {
    const { EtcdLeaseInvalidError } = await loadEtcd3Module()
    if (err instanceof EtcdLeaseInvalidError) {
      leases.forget(leaseId)
      return false
    }
    throw new CoordinatorError('etcd did not answer the lease renewal', {
      leaseId,
      cause: err instanceof Error ? err.message : String(err),
    })
  }
  const renewedAtMs = Date.now()
  const space = await namespace()
  for (;;) {
    const { nodeSession } = entry
    const leaseValue: SerializedLease = {
      id: leaseId,
      kind: entry.kind,
      clusterId: entry.clusterId,
      holderId: entry.holderId,
      ttlMs,
      grantedAtMs: renewedAtMs,
      expiresAtMs: renewedAtMs + ttlMs,
      metadata: cloneMetadata(entry.metadata),
    }
    const value =
      entry.kind === 'node-session' && nodeSession
        ? JSON.stringify({ ...nodeSession, lease: leaseValue })
        : serializeLease(leaseValue)
    let refreshed: boolean
    try {
      const result = await space
        .if(entry.key, 'Lease', '==', leaseId)
        .then(space.put(entry.key).value(value).ignoreLease())
        .commit()
      refreshed = result.succeeded === true
    } catch {
      return true
    }
    if (!refreshed) {
      leases.forget(leaseId)
      return false
    }
    if (entry.nodeSession === nodeSession) break
  }
  entry.ttlMs = ttlMs
  return true
}
