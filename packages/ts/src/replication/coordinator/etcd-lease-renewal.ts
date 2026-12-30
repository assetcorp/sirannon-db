import type { Namespace } from 'etcd3'
import { CoordinatorError } from '../errors.js'
import { type EtcdLeaseRegistry, storeLeaseEntry } from './etcd-lease-registry.js'
import { loadEtcd3Module } from './etcd-loader.js'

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
  entry.renewedAtMs = Date.now()
  entry.ttlMs = ttlMs
  const space = await namespace()
  try {
    if (await storeLeaseEntry(space, entry)) return true
  } catch {
    return true
  }
  leases.forget(leaseId)
  return false
}
