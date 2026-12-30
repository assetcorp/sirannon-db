import type { Namespace } from 'etcd3'
import { CoordinatorError } from '../errors.js'
import { parseNodeSession, type SerializedNodeSession } from './etcd-codec.js'
import { nodeSessionKey, ttlMsToSeconds } from './etcd-connection.js'
import { type EtcdLeaseRegistry, revokeLeaseQuietly } from './etcd-lease-registry.js'
import { loadEtcd3Module } from './etcd-loader.js'
import { cloneCompatibility, cloneMetadata } from './group-rules.js'
import type { CoordinatorNodeSession, RegisterNodeSessionInput } from './types.js'

const SESSION_REGISTRATION_ATTEMPTS = 3

/**
 * Returns a new etcd session that records one node as a live member of its cluster, and replaces any session that an
 * earlier process of the same node left behind. The function grants a lease, writes the session under that lease
 * only while the stored session is the one that it read, and tracks the lease so that the coordinator can renew it.
 *
 * @param namespace - The etcd namespace that holds the coordinator's keys.
 * @param leases - The registry of leases that this coordinator granted.
 * @param input - The node and the addresses, groups, and versions to record.
 * @returns The session as etcd stores it.
 * @throws CoordinatorError when the session changes or its lease expires on all three tries.
 */
export async function registerEtcdNodeSession(
  namespace: Namespace,
  leases: EtcdLeaseRegistry,
  input: RegisterNodeSessionInput,
): Promise<CoordinatorNodeSession> {
  const { clusterId, nodeId, ttlMs } = input
  const key = nodeSessionKey(clusterId, nodeId)
  const ttlSeconds = ttlMsToSeconds(ttlMs)
  const metadata = cloneMetadata(input.metadata)
  const nodeSession: Omit<SerializedNodeSession, 'lease'> = {
    clusterId,
    nodeId,
    endpoint: input.endpoint,
    replicationEndpoint: input.replicationEndpoint,
    groupIds: [...(input.groupIds ?? [])],
    dataBearing: input.dataBearing ?? true,
    voting: input.voting ?? true,
    compatibility: cloneCompatibility(input.compatibility),
    ...(input.featureLevel === undefined ? {} : { featureLevel: input.featureLevel }),
    metadata,
  }

  for (let attempt = 0; attempt < SESSION_REGISTRATION_ATTEMPTS; attempt++) {
    const existing = await namespace.get(key).string()
    const transaction =
      existing === null ? namespace.if(key, 'Create', '==', 0) : namespace.if(key, 'Value', '==', existing)
    const lease = namespace.lease(ttlSeconds)
    const leaseId = await lease.grant()
    let tracked = false
    try {
      const grantedAtMs = Date.now()
      const rawSession = JSON.stringify({
        ...nodeSession,
        lease: {
          id: leaseId,
          kind: 'node-session',
          clusterId,
          holderId: nodeId,
          ttlMs,
          grantedAtMs,
          expiresAtMs: grantedAtMs + ttlMs,
          metadata,
        },
      })
      const result = await transaction.then(namespace.put(key).value(rawSession).lease(leaseId)).commit()
      if (!result.succeeded || lease.revoked()) continue
      await leases.discardSuperseded(key, leaseId)
      if (lease.revoked()) continue
      leases.track(lease, {
        leaseId,
        key,
        ttlMs,
        ttlSeconds,
        kind: 'node-session',
        clusterId,
        holderId: nodeId,
        storeId: result.header.cluster_id,
        metadata,
        nodeSession,
      })
      tracked = true
      return parseNodeSession(rawSession)
    } catch (error) {
      const { EtcdLeaseInvalidError } = await loadEtcd3Module()
      if (!(error instanceof EtcdLeaseInvalidError)) throw error
    } finally {
      if (!tracked) await revokeLeaseQuietly(lease)
    }
  }
  throw new CoordinatorError(
    `Could not register node '${nodeId}' with a live lease after ${SESSION_REGISTRATION_ATTEMPTS} attempts`,
  )
}

/**
 * Records the feature level that a node supports once it has checked its driver. The function removes the metadata that
 * marked the driver as unchecked, and keeps the session's lease. When two calls overlap, etcd keeps the level of the
 * later call.
 *
 * @param namespace - The etcd namespace that holds the coordinator's keys.
 * @param leases - The registry of leases that this coordinator granted.
 * @param leaseId - The lease of the session.
 * @param featureLevel - The highest feature level that the node supports.
 * @returns True once etcd stores the level, and false when the lease no longer holds the node's session.
 * @throws CoordinatorError when the session changes on all three tries.
 * @internal
 */
export async function updateEtcdSessionFeatureLevel(
  namespace: Namespace,
  leases: EtcdLeaseRegistry,
  leaseId: string,
  featureLevel: number,
): Promise<boolean> {
  const entry = leases.get(leaseId)
  if (!entry?.nodeSession) return false
  entry.metadata = undefined
  entry.nodeSession = { ...entry.nodeSession, featureLevel, metadata: undefined }
  for (let attempt = 0; attempt < SESSION_REGISTRATION_ATTEMPTS; attempt++) {
    const stored = await namespace.get(entry.key).string()
    if (stored === null || parseNodeSession(stored).lease.id !== leaseId) return false
    const latest = { ...JSON.parse(stored), featureLevel: entry.nodeSession.featureLevel, metadata: undefined }
    const result = await namespace
      .if(entry.key, 'Value', '==', stored)
      .and(entry.key, 'Lease', '==', leaseId)
      .then(namespace.put(entry.key).value(JSON.stringify(latest)).ignoreLease())
      .commit()
    if (result.succeeded) return true
  }
  throw new CoordinatorError(
    `The session of node '${entry.holderId}' changed while the coordinator recorded its feature level`,
  )
}
