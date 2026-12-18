import type { ICompare, Namespace } from 'etcd3'
import { parseNodeSession } from './etcd-codec.js'
import { nodeSessionPrefix } from './etcd-connection.js'
import { cloneReplicationGroupState } from './group-rules.js'
import type { CoordinatorNodeSession, ReplicationGroupState } from './types.js'

const ETCD_COMPARE_MOD_REVISION = 2
const ETCD_COMPARE_LESS = 2
const LAST_BYTE_VALUE = 0xff

interface EtcdResponse {
  header: { revision: string; cluster_id: string }
}

/**
 * Returns a group state stamped with the revision and store of the etcd write that stored it.
 *
 * @param state - The state that the write stored.
 * @param response - The etcd response to that write.
 * @returns A copy of the state with its version and store ID.
 * @internal
 */
export function storedAt(state: ReplicationGroupState, response: EtcdResponse): ReplicationGroupState {
  return {
    ...cloneReplicationGroupState(state),
    version: BigInt(response.header.revision),
    storeId: response.header.cluster_id,
  }
}

function rangeEndAfter(prefix: Buffer): Buffer {
  for (let index = prefix.length - 1; index >= 0; index--) {
    const byte = prefix[index]
    if (byte !== undefined && byte < LAST_BYTE_VALUE) {
      const end = Buffer.from(prefix.subarray(0, index + 1))
      end[index] = byte + 1
      return end
    }
  }
  return Buffer.from([0])
}

/**
 * Returns every live session in a cluster and adds a condition that fails the write when a session registers or
 * changes after the read.
 *
 * @param namespace - The coordinator's etcd namespace.
 * @param clusterId - The cluster whose sessions to read.
 * @param fences - Receives the condition for {@link commitGroupPut}.
 * @returns The sessions whose keys hold the lease that each session records.
 * @internal
 */
export async function readFencedClusterSessions(
  namespace: Namespace,
  clusterId: string,
  fences: ICompare[],
): Promise<CoordinatorNodeSession[]> {
  const prefix = nodeSessionPrefix(clusterId)
  const read = await namespace.getAll().prefix(prefix).exec()
  const sessions: CoordinatorNodeSession[] = []
  for (const kv of read.kvs) {
    if (!kv.lease || kv.lease === '0') continue
    const session = parseNodeSession(kv.value.toString())
    if (session.clusterId === clusterId && session.lease.id === kv.lease) sessions.push(session)
  }
  const key = Buffer.concat([namespace.prefix, Buffer.from(prefix)])
  fences.push({
    key,
    range_end: rangeEndAfter(key),
    target: ETCD_COMPARE_MOD_REVISION,
    result: ETCD_COMPARE_LESS,
    mod_revision: (BigInt(read.header.revision) + 1n).toString(),
  })
  return sessions
}

/**
 * Stores a group record when every condition of the transaction holds, together with every fence that
 * {@link readFencedClusterSessions} added.
 *
 * @param namespace - The coordinator's etcd namespace.
 * @param compare - The transaction's conditions.
 * @param key - The group's key.
 * @param value - The serialised group record.
 * @param fences - The conditions over key ranges, which the store checks inside the transaction.
 * @returns The etcd response when the store wrote the record, or null when a condition failed.
 * @internal
 */
export async function commitGroupPut(
  namespace: Namespace,
  compare: ReturnType<Namespace['if']>,
  key: string,
  value: string,
  fences: ICompare[],
): Promise<EtcdResponse | null> {
  const put = namespace.put(key).value(value)
  if (!fences.length) {
    const result = await compare.then(put).commit()
    return result.succeeded ? result : null
  }
  const result = await compare
    .then({ request_txn: { compare: fences, success: [await put.op()], failure: [] } })
    .commit()
  return result.succeeded && result.responses[0]?.response_txn?.succeeded ? result : null
}
