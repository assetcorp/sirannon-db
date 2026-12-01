import type { NodeHealthState } from './types.js'

/**
 * Reports the machine's coordinator session and the health of its attached groups.
 *
 * @public
 */
export interface ReplicationNodeStatus {
  /**
   * Identifies the machine in the coordinator cluster.
   *
   * @public
   */
  nodeId: string
  /**
   * Reports whether this process holds the machine's session lease.
   *
   * @public
   */
  connected: boolean
  /**
   * Reports whether this node holds the cluster controller lease or is waiting for it.
   *
   * @public
   */
  controller: 'active' | 'standby' | 'disabled' | 'lost'
  /**
   * Reports whether the controller lease holder supports a feature level below 4.
   *
   * @public
   */
  incompatibleController: boolean
  /**
   * Counts the attached groups in each health state.
   *
   * @public
   */
  groups: Record<NodeHealthState, number>
}
