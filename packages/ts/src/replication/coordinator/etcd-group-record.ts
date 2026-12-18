import type { ICompare, Namespace } from 'etcd3'
import { FIRST_PRIMARY_TERM } from '../engine/constants.js'
import { CoordinatorError, TopologyError } from '../errors.js'
import { parseGroupState, parseNodeSession, serializeGroupState } from './etcd-codec.js'
import { nodeSessionKey, replicationGroupKey } from './etcd-connection.js'
import { readFencedClusterSessions } from './etcd-session-fence.js'
import { assertMemberFeatureLevels, supportedFeatureLevel } from './feature-level-rules.js'
import { prepareGroupOverwrite } from './group-overwrite.js'
import { assertPrimaryInGroup, assertVoterCap, normaliseNodeIds, PAGE_FEATURE_LEVEL } from './group-rules.js'
import { createPageBase, type PageCreation } from './page-creation.js'
import { olderHostedSession, olderHostedSessionReason } from './page-upgrade.js'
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

/**
 * Checks the first primary's lease, and that no shared node of an earlier release holds a live session, in the
 * transaction that creates the group.
 * @param namespace - The coordinator's etcd namespace.
 * @param input - The group and the primary's operation to commit its first snapshot.
 * @param compare - The transaction that checks that the group does not exist.
 * @param fences - Receives the condition that fails the creation when a session registers after the check.
 * @returns The first durable position for a new page group, or undefined for row replication.
 * @throws CoordinatorError without the first primary's live session, and while a shared node of an earlier release
 * holds a live session.
 * @internal
 */
export async function firstPagePosition(
  namespace: Namespace,
  input: SetReplicationGroupStateInput & PageCreation,
  compare: ReturnType<Namespace['if']>,
  fences: ICompare[],
) {
  if (input.featureLevel !== PAGE_FEATURE_LEVEL) return
  const create = input[createPageBase]
  const id = input.currentPrimary?.nodeId
  if (
    !create ||
    !id ||
    input.primaryTerm !== FIRST_PRIMARY_TERM ||
    input.inSyncNodeIds?.length !== 1 ||
    input.inSyncNodeIds[0] !== id ||
    input.inSyncMajorityTerm !== undefined
  )
    throw new RangeError('Only the first primary can create a group with page replication')
  const voters = normaliseNodeIds(input.votingDataBearingNodeIds, 'votingDataBearingNodeIds')
  assertPrimaryInGroup(input.currentPrimary ?? null, voters)
  assertVoterCap(voters.length, input.groupId)
  const sessions = await compareMemberSessions(namespace, input.clusterId, [id], compare)
  const session = sessions.get(id)
  if (
    !session ||
    session.lease.id !== input.inSyncSessionLeases?.[id] ||
    supportedFeatureLevel(session) < PAGE_FEATURE_LEVEL
  )
    throw new CoordinatorError('Creating a page group requires the live session of its first primary')
  const older = olderHostedSession(await readFencedClusterSessions(namespace, input.clusterId, fences))
  if (older) throw new CoordinatorError(olderHostedSessionReason(older))
  return create()
}
