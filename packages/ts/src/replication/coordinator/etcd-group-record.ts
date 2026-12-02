import type { Namespace } from 'etcd3'
import { CoordinatorError, TopologyError } from '../errors.js'
import { parseGroupState, parseNodeSession, serializeGroupState } from './etcd-codec.js'
import { nodeSessionKey, replicationGroupKey } from './etcd-connection.js'
import { assertMemberFeatureLevels } from './feature-level-rules.js'
import { prepareGroupOverwrite } from './group-overwrite.js'
import type { CoordinatorNodeSession, ReplicationGroupState, SetReplicationGroupStateInput } from './types.js'

export function assertActiveGroup(state: ReplicationGroupState): void {
  if (state.retiredToClusterId !== undefined)
    throw new TopologyError(`Replication group '${state.groupId}' moved to cluster '${state.retiredToClusterId}'`)
}

export async function readGroupRecord(namespace: Namespace, key: string) {
  const response = await namespace.get(key).exec()
  const kv = response.kvs[0]
  if (!kv) return null
  const raw = kv.value.toString('utf8')
  return { raw, state: parseGroupState(raw, { version: BigInt(kv.mod_revision), storeId: response.header.cluster_id }) }
}

export async function overwriteGroupRecord(namespace: Namespace, input: SetReplicationGroupStateInput) {
  const key = replicationGroupKey(input.clusterId, input.groupId)
  for (let attempt = 0; attempt < 5; attempt++) {
    const current = await readGroupRecord(namespace, key)
    if (current) assertActiveGroup(current.state)
    const { state, membersToCheck } = prepareGroupOverwrite(input, current?.state ?? null, Date.now())
    const compare = namespace.if(key, 'Mod', '==', current?.state.version.toString() ?? '0')
    if (membersToCheck.length) {
      const sessions = await compareMemberSessions(namespace, input.clusterId, membersToCheck, compare)
      assertMemberFeatureLevels(membersToCheck, state.featureLevel, id => sessions.get(id) ?? null)
    }
    const response = await compare.then(namespace.put(key).value(serializeGroupState(state))).commit()
    if (response.succeeded) return { state, response }
  }
  throw new CoordinatorError(`Replication group '${input.groupId}' or a member session changed during its overwrite`)
}

export async function compareMemberSessions(
  namespace: Namespace,
  clusterId: string,
  members: readonly string[],
  compare: ReturnType<Namespace['if']>,
) {
  const keys = members.map(id => nodeSessionKey(clusterId, id))
  const result = await namespace.kv.txn({ success: await Promise.all(keys.map(key => namespace.get(key).op())) })
  const sessions = new Map<string, CoordinatorNodeSession>()
  for (const [index, id] of members.entries()) {
    const kv = result.responses[index]?.response_range?.kvs[0]
    if (!kv || !kv.lease || kv.lease === '0') continue
    const session = parseNodeSession(kv.value.toString())
    if (session.nodeId !== id || session.clusterId !== clusterId || session.lease.id !== kv.lease) continue
    if (session.featureLevel !== undefined && (!Number.isSafeInteger(session.featureLevel) || session.featureLevel < 1))
      continue
    sessions.set(id, session)
    compare.and(keys[index], 'Mod', '==', kv.mod_revision).and(keys[index], 'Lease', '==', kv.lease)
  }
  return sessions
}
