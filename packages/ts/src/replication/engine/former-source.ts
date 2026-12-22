import {
  deletePeerState,
  selectAppliedSourceExists,
  selectFormerSourceReplicas,
  upsertFormerSourceReplicas,
} from '../../core/system-catalog/index.js'
import type { NodeInfo } from '../types.js'
import type { ReplicationEngine } from './engine.js'

/**
 * Records, outside coordinator mode, that a node whose changes this node once applied has come back as this node's
 * replica, and forgets its progress from before, which counts positions in the other node's log. The record tells the
 * new primary to keep the changes that the replica has yet to confirm, while a former primary that never comes back
 * holds nothing.
 *
 * @param engine - The engine that the peer has connected to.
 * @param peer - The peer.
 * @returns A promise that settles once the record matches the role with which the peer connected.
 *
 * @internal
 */
export async function noteFormerSourceRole(engine: ReplicationEngine, peer: NodeInfo): Promise<void> {
  const { topology } = engine.config
  if (engine.isCoordinatorMode() || topology.requiresConflictResolution()) return
  const receives = topology.shouldReplicateTo(peer.id, peer.role)
  await engine.writerConn.transaction(async tx => {
    const replicas = await selectFormerSourceReplicas(tx)
    if (replicas.includes(peer.id) === receives) return
    if (!receives) {
      await upsertFormerSourceReplicas(
        tx,
        replicas.filter(id => id !== peer.id),
      )
      return
    }
    if (!(await selectAppliedSourceExists(tx, peer.id))) return
    await deletePeerState(tx, peer.id)
    await upsertFormerSourceReplicas(tx, [...replicas, peer.id])
  })
}
