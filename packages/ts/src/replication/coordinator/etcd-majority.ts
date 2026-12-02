import type { Namespace } from 'etcd3'
import { nodeSessionKey } from './etcd-connection.js'
import { majorityOf, recordInSyncMajority, SHARED_NODE_FEATURE_LEVEL } from './group-rules.js'
import type { ReplicationGroupState } from './types.js'

export async function proveInSyncMajority(
  namespace: Namespace,
  compare: ReturnType<Namespace['if']>,
  state: ReplicationGroupState,
  proven: bigint,
): Promise<ReplicationGroupState> {
  if (state.featureLevel < SHARED_NODE_FEATURE_LEVEL) return recordInSyncMajority(state)
  if (proven >= state.primaryTerm) return state
  const needed = majorityOf(state.votingDataBearingNodeIds.length)
  const candidates = state.inSyncNodeIds.filter(
    id => state.votingDataBearingNodeIds.includes(id) && state.inSyncSessionLeases?.[id],
  )
  const prior = state.inSyncMajorityTerm === proven ? state : { ...state, inSyncMajorityTerm: proven }
  if (candidates.length < needed) return prior
  const keys = candidates.map(id => nodeSessionKey(state.clusterId, id))
  const live = await namespace.kv.txn({ success: await Promise.all(keys.map(key => namespace.get(key).op())) })
  const voters = candidates.flatMap((id, i) =>
    live.responses[i]?.response_range?.kvs[0]?.lease === state.inSyncSessionLeases?.[id] ? [i] : [],
  )
  if (voters.length < needed) return prior
  for (const i of voters.slice(0, needed))
    compare.and(keys[i], 'Lease', '==', state.inSyncSessionLeases?.[candidates[i]] ?? '')
  return { ...prior, inSyncMajorityTerm: state.primaryTerm }
}
