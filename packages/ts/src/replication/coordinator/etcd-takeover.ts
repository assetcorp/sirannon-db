import type { Namespace } from 'etcd3'
import { serializeGroupState } from './etcd-codec.js'
import { nodeSessionKey, replicationGroupKey } from './etcd-connection.js'
import { assertActiveGroup, readGroupRecord } from './etcd-group-record.js'
import { proveInSyncMajority } from './etcd-majority.js'
import { assertNonEmpty, cloneReplicationGroupState } from './group-rules.js'
import type { AdmitTakeoverCandidateInput, RecordHistoryTailInput } from './takeover-inputs.js'
import {
  countedTakeoverWitnesses,
  currentHistoryTail,
  nextHistoryTailState,
  nextTakeoverAdmissionState,
} from './takeover-rules.js'
import type { ReplicationGroupState } from './types.js'

interface StoredGroup {
  state: ReplicationGroupState
}

function maintenanceKey(clusterId: string, nodeId: string): string {
  return 'clusters/' + encodeURIComponent(clusterId) + '/maintenance/' + encodeURIComponent(nodeId)
}

function assertTakeoverInput(input: { clusterId: string; groupId: string; nodeId: string; sessionLeaseId: string }) {
  assertNonEmpty(input.clusterId, 'clusterId')
  assertNonEmpty(input.groupId, 'groupId')
  assertNonEmpty(input.nodeId, 'nodeId')
  assertNonEmpty(input.sessionLeaseId, 'sessionLeaseId')
}

async function commitGroup(
  namespace: Namespace,
  key: string,
  compare: ReturnType<Namespace['if']>,
  next: ReplicationGroupState,
): Promise<ReplicationGroupState | null> {
  const result = await compare.then(namespace.put(key).value(serializeGroupState(next))).commit()
  if (!result.succeeded) return (await readGroupRecord(namespace, key))?.state ?? null
  return {
    ...cloneReplicationGroupState(next),
    version: BigInt(result.header.revision),
    storeId: result.header.cluster_id,
  }
}

async function readActiveGroup(namespace: Namespace, key: string): Promise<StoredGroup | null> {
  const stored = await readGroupRecord(namespace, key)
  if (stored) assertActiveGroup(stored.state)
  return stored
}

async function pinInSyncSessions(
  namespace: Namespace,
  state: ReplicationGroupState,
  compare: ReturnType<Namespace['if']>,
): Promise<Map<string, string>> {
  const leases = new Map<string, string>()
  for (const nodeId of state.inSyncNodeIds.filter(id => state.votingDataBearingNodeIds.includes(id))) {
    const key = nodeSessionKey(state.clusterId, nodeId)
    const session = (await namespace.get(key).exec()).kvs[0]
    if (session) {
      leases.set(nodeId, session.lease)
      compare.and(key, 'Lease', '==', session.lease)
    } else compare.and(key, 'Version', '==', 0)
  }
  return leases
}

/**
 * Returns the group state after one voter records its newest history transaction in etcd, in one transaction that
 * also checks the group's version and the voter's session lease.
 *
 * @param namespace - The coordinator's etcd namespace.
 * @param input - The voter's report.
 * @returns The group state after the write, the state as it stands when the write changes nothing or etcd refuses it,
 * or null when etcd holds no state for the group.
 *
 * @internal
 */
export async function recordEtcdHistoryTail(
  namespace: Namespace,
  input: RecordHistoryTailInput,
): Promise<ReplicationGroupState | null> {
  assertTakeoverInput(input)
  const key = replicationGroupKey(input.clusterId, input.groupId)
  const stored = await readActiveGroup(namespace, key)
  if (!stored) return null
  const { state } = stored
  const compare = namespace
    .if(key, 'Mod', '==', state.version.toString())
    .and(nodeSessionKey(input.clusterId, input.nodeId), 'Lease', '==', input.sessionLeaseId)
  const inSync = await pinInSyncSessions(namespace, state, compare)
  const liveLease = (nodeId: string) => (nodeId === input.nodeId ? input.sessionLeaseId : inSync.get(nodeId))
  const next = nextHistoryTailState(state, input, liveLease, Date.now())
  if (next === state) return cloneReplicationGroupState(state)
  return commitGroup(namespace, key, compare, next)
}

/**
 * Returns the group state after etcd admits a takeover candidate to the in-sync set, in one transaction that checks
 * the group's version, the candidate's session lease and maintenance record, and the session lease of every counted
 * witness.
 *
 * @param namespace - The coordinator's etcd namespace.
 * @param input - The candidate's request.
 * @returns The group state after the admission, the state as it stands when the request admits nothing or etcd
 * refuses it, or null when etcd holds no state for the group.
 *
 * @internal
 */
export async function admitEtcdTakeoverCandidate(
  namespace: Namespace,
  input: AdmitTakeoverCandidateInput,
): Promise<ReplicationGroupState | null> {
  assertTakeoverInput(input)
  const key = replicationGroupKey(input.clusterId, input.groupId)
  const stored = await readActiveGroup(namespace, key)
  if (!stored) return null
  const { state } = stored
  const compare = namespace
    .if(key, 'Mod', '==', state.version.toString())
    .and(nodeSessionKey(input.clusterId, input.nodeId), 'Lease', '==', input.sessionLeaseId)
    .and(maintenanceKey(input.clusterId, input.nodeId), 'Version', '==', 0)
  const inSync = await pinInSyncSessions(namespace, state, compare)
  const liveLease = (nodeId: string) => {
    if (nodeId === input.nodeId) return input.sessionLeaseId
    return inSync.get(nodeId) ?? currentHistoryTail(state, nodeId)?.sessionLeaseId
  }
  const next = nextTakeoverAdmissionState(state, input, liveLease, Date.now())
  if (next === state) return cloneReplicationGroupState(state)
  for (const nodeId of countedTakeoverWitnesses(state, input, liveLease))
    if (!inSync.has(nodeId))
      compare.and(nodeSessionKey(input.clusterId, nodeId), 'Lease', '==', liveLease(nodeId) ?? '')
  return commitGroup(
    namespace,
    key,
    compare,
    await proveInSyncMajority(namespace, compare, next, state.inSyncMajorityTerm),
  )
}
