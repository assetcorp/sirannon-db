import { PAGE_FEATURE_LEVEL, ROW_EXPIRY_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import { createPageBase } from '../coordinator/page-creation.js'
import type { ReplicationGroupState } from '../coordinator/types.js'
import { CoordinatorError, ReplicationError } from '../errors.js'
import { pageGroups } from '../pages/registry.js'
import type { CoordinatorModeConfig } from '../types.js'
import { FIRST_PRIMARY_TERM, SUPPORTED_FEATURE_LEVEL } from './constants.js'
import { validateExistingRows } from './copy-snapshot.js'
import type { ReplicationEngine } from './engine.js'
import { recordFirstPrimaryTermStart } from './term-history.js'

function localCoordinatorPrimary(engine: ReplicationEngine): { nodeId: string; endpoint?: string } {
  const endpoint = engine.config.coordinator?.endpoint
  return endpoint ? { nodeId: engine.nodeId, endpoint } : { nodeId: engine.nodeId }
}

/**
 * Opens the recorded group or asks the first primary to create it.
 * @param engine - The database that joins the group.
 * @param config - The group's coordinator and voters.
 * @param installed - Whether the database already holds a page history.
 * @returns The coordinator's decision, or null while a hosted replica waits for its primary.
 * @internal
 */
export async function openReplicationGroup(
  engine: ReplicationEngine,
  config: CoordinatorModeConfig,
  installed: boolean,
): Promise<{ state: ReplicationGroupState; created: boolean } | null> {
  const coordinator = config.coordinator
  const existing = await coordinator.getReplicationGroupState(config.clusterId, config.groupId)
  const pages = pageGroups.get(engine)
  const createsAsPrimary = engine.config.topology.role === 'primary'
  const requested = createsAsPrimary ? pages?.creationLevel : undefined
  const level = existing?.featureLevel ?? requested ?? ROW_EXPIRY_FEATURE_LEVEL
  if (installed && level !== PAGE_FEATURE_LEVEL)
    throw new ReplicationError('The installed database requires a group with page replication')
  if (engine.host && !installed) {
    const tables =
      level === PAGE_FEATURE_LEVEL
        ? await engine.log.getTablesInFkOrder(engine.writerConn)
        : await validateExistingRows(engine)
    for (const table of tables) await engine.tracker?.watch(engine.writerConn, table)
  }
  if (existing) return { state: existing, created: false }
  if (engine.host && !createsAsPrimary) return null
  if (config.votingDataBearingNodeIds) {
    if (createsAsPrimary && level !== PAGE_FEATURE_LEVEL)
      await recordFirstPrimaryTermStart(engine, config.votingDataBearingNodeIds)
    const opened = await coordinator.createReplicationGroupState({
      clusterId: config.clusterId,
      groupId: config.groupId,
      votingDataBearingNodeIds: config.votingDataBearingNodeIds,
      currentPrimary: createsAsPrimary ? localCoordinatorPrimary(engine) : null,
      primaryTerm: FIRST_PRIMARY_TERM,
      inSyncNodeIds: [engine.nodeId],
      compatibility: config.compatibility,
      featureLevel: engine.host ? level : SUPPORTED_FEATURE_LEVEL,
      ...(pages && level === PAGE_FEATURE_LEVEL ? { [createPageBase]: () => pages.createBase() } : {}),
      ...(engine.host?.lease ? { inSyncSessionLeases: { [engine.nodeId]: engine.host.lease } } : {}),
    })
    if (opened.state && level === PAGE_FEATURE_LEVEL && !opened.created)
      throw new CoordinatorError('Another primary created the replication group')
    if (opened.state) return { state: opened.state, created: opened.created }
  }
  throw new CoordinatorError(`Replication group '${config.groupId}' is not registered`)
}
