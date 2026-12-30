import type { Namespace } from 'etcd3'
import { parseLease, serializeLease } from './etcd-codec.js'
import { controllerLeaseKey, ttlMsToSeconds } from './etcd-connection.js'
import { type EtcdLeaseRegistry, readLeaseAt, revokeLeaseQuietly } from './etcd-lease-registry.js'
import { loadEtcd3Module } from './etcd-loader.js'
import {
  assertReadFromWatchedCluster,
  connectEtcdWatch,
  type EtcdWatchers,
  followEtcdCluster,
  type OpenedEtcdWatch,
} from './etcd-watches.js'
import { cloneMetadata } from './group-rules.js'
import type {
  AcquireControllerLeaseInput,
  AcquireControllerLeaseResult,
  ControllerLeaseWatcher,
  CoordinatorLease,
  CoordinatorWatchDisposer,
} from './types.js'

export async function acquireEtcdControllerLease(
  namespace: Namespace,
  leases: EtcdLeaseRegistry,
  input: AcquireControllerLeaseInput,
): Promise<AcquireControllerLeaseResult> {
  const { clusterId, holderId, ttlMs } = input
  const metadata = cloneMetadata(input.metadata)
  const key = controllerLeaseKey(clusterId)
  const ttlSeconds = ttlMsToSeconds(ttlMs)
  const lease = namespace.lease(ttlSeconds)
  const leaseId = await lease.grant()
  let tracked = false
  try {
    const grantedAtMs = Date.now()
    const value = serializeLease({
      id: leaseId,
      kind: 'controller',
      clusterId,
      holderId,
      ttlMs,
      grantedAtMs,
      expiresAtMs: grantedAtMs + ttlMs,
      metadata,
    })
    const result = await namespace
      .if(key, 'Create', '==', 0)
      .then(namespace.put(key).value(value).lease(leaseId))
      .commit()
    if (result.succeeded && !lease.revoked()) {
      leases.track(lease, {
        leaseId,
        key,
        ttlMs,
        ttlSeconds,
        kind: 'controller',
        clusterId,
        holderId,
        metadata,
        renewedAtMs: grantedAtMs,
        revision: result.header.revision,
      })
      tracked = true
      return { acquired: true, lease: parseLease(value) }
    }
  } catch (error) {
    const { EtcdLeaseInvalidError } = await loadEtcd3Module()
    if (!(error instanceof EtcdLeaseInvalidError)) throw error
  } finally {
    if (!tracked) await revokeLeaseQuietly(lease)
  }
  return { acquired: false, lease: await readLeaseAt(namespace, key) }
}

export async function watchEtcdControllerLease(
  namespace: Namespace,
  clusterId: string,
  watcher: ControllerLeaseWatcher,
  watchers: EtcdWatchers,
  onWatcherError?: (error: Error) => void,
): Promise<CoordinatorWatchDisposer> {
  const key = controllerLeaseKey(clusterId)
  const report = (holder: CoordinatorLease | null) => {
    try {
      watcher(holder)
    } catch (err: unknown) {
      onWatcherError?.(err instanceof Error ? err : new Error(String(err)))
    }
  }

  const open = async (): Promise<OpenedEtcdWatch> => {
    let holder: CoordinatorLease | null = null
    let reading = true
    let changedWhileReading = false
    const record = (next: CoordinatorLease | null) => {
      holder = next
      if (reading) {
        changedWhileReading = true
        return
      }
      report(holder)
    }

    const opened = await connectEtcdWatch(namespace.watch().key(key))
    const etcdWatcher = opened.watcher
    etcdWatcher.on('put', kv => {
      record(parseLease(kv.value.toString('utf8')))
    })
    etcdWatcher.on('delete', () => {
      record(null)
    })
    etcdWatcher.on('error', err => {
      onWatcherError?.(err instanceof Error ? err : new Error(String(err)))
    })

    try {
      const response = await namespace.get(key).exec()
      assertReadFromWatchedCluster(opened, response.header.cluster_id)
      const value = response.kvs[0]?.value.toString('utf8')
      if (!changedWhileReading) {
        holder = value ? parseLease(value) : null
      }
    } catch (err: unknown) {
      await etcdWatcher.cancel().catch(() => undefined)
      throw err
    }

    reading = false
    report(holder)
    return opened
  }

  return followEtcdCluster(open, watchers, onWatcherError)
}
