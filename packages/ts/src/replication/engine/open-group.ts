import { PAGE_COMMITS_TABLE } from '../../core/internal-tables.js'
import { selectMetaValue } from '../../core/system-catalog/meta-table.js'
import { selectPageCommit } from '../../core/system-catalog/page-commits-table.js'
import { selectTableExists } from '../../core/system-catalog/sqlite-catalog.js'
import {
  COMPACT_VERSIONS_FEATURE_LEVEL,
  PAGE_FEATURE_LEVEL,
  ROW_EXPIRY_FEATURE_LEVEL,
} from '../coordinator/group-rules.js'
import { createPageBase } from '../coordinator/page-creation.js'
import { OlderSessionError } from '../coordinator/page-upgrade.js'
import type { CreateReplicationGroupStateResult, ReplicationGroupState } from '../coordinator/types.js'
import { CoordinatorError, ReplicationError } from '../errors.js'
import { PAGE_BASE, removeBase } from '../pages/base.js'
import { pageGroups } from '../pages/registry.js'
import type { CoordinatorModeConfig } from '../types.js'
import { FIRST_PRIMARY_TERM, SUPPORTED_FEATURE_LEVEL } from './constants.js'
import { validateExistingRows } from './copy-snapshot.js'
import type { ReplicationEngine } from './engine.js'
import { assertSupportedFeatureLevel, missingForPages, supportedGroupLevel } from './group-state-version.js'
import { newGroupLevel, sessionsBelowPages, warnOfRowReplication } from './new-group-level.js'
import { recordFirstPrimaryTermStart } from './term-history.js'

const CREATION_ATTEMPTS = 3

interface OpenedGroup {
  state: ReplicationGroupState
  created: boolean
}

function localCoordinatorPrimary(engine: ReplicationEngine): { nodeId: string; endpoint?: string } {
  const endpoint = engine.config.coordinator?.endpoint
  return endpoint ? { nodeId: engine.nodeId, endpoint } : { nodeId: engine.nodeId }
}

async function watchTables(engine: ReplicationEngine, level: number): Promise<void> {
  if (!engine.host) return
  const tables =
    level >= PAGE_FEATURE_LEVEL
      ? await engine.log.getTablesInFkOrder(engine.writerConn)
      : await validateExistingRows(engine)
  for (const table of tables) await engine.tracker?.watch(engine.writerConn, table)
}

function assertKeepsPages(installed: boolean, level: number): void {
  if (installed && level < PAGE_FEATURE_LEVEL)
    throw new ReplicationError('The installed database requires a group with page replication')
}

function assertCreatesPages(engine: ReplicationEngine, groupId: string, level: number): void {
  const supported = supportedGroupLevel(engine)
  if (supported >= level) return
  throw new ReplicationError(
    `This node supports levels up to ${supported}, so it cannot create replication group '${groupId}' at level ${level}. ${missingForPages(engine)}`,
  )
}

async function createGroup(
  engine: ReplicationEngine,
  config: CoordinatorModeConfig,
  level: number,
): Promise<CreateReplicationGroupStateResult> {
  const voters = config.votingDataBearingNodeIds
  if (!voters) return { state: null, created: false }
  const createsAsPrimary = engine.config.topology.role === 'primary'
  const pages = level >= PAGE_FEATURE_LEVEL ? pageGroups.get(engine) : undefined
  if (createsAsPrimary && !pages) await recordFirstPrimaryTermStart(engine, voters)
  const opened = await config.coordinator.createReplicationGroupState({
    clusterId: config.clusterId,
    groupId: config.groupId,
    votingDataBearingNodeIds: voters,
    currentPrimary: createsAsPrimary ? localCoordinatorPrimary(engine) : null,
    primaryTerm: FIRST_PRIMARY_TERM,
    inSyncNodeIds: [engine.nodeId],
    compatibility: config.compatibility,
    featureLevel: engine.host ? level : SUPPORTED_FEATURE_LEVEL,
    ...(pages ? { [createPageBase]: () => pages.createBase(config.clusterId, level) } : {}),
    ...(engine.host?.lease ? { inSyncSessionLeases: { [engine.nodeId]: engine.host.lease } } : {}),
  })
  if (pages && opened.state?.pageSnapshotId) await pages.installation.finishCreation(opened.state.pageSnapshotId)
  return opened
}

/**
 * Returns whether a database holds the page history of a group. A primary that stops while it creates a group with page
 * replication can leave the first page commit in its file without a group in the coordinator. The function removes that
 * commit when the node's receipt marks it as an unfinished creation of the same group in the same cluster. It keeps the
 * commit while the coordinator records the group with page replication and without a first commit, because an operator
 * can restore such a record from the primary's file.
 *
 * @param engine - The engine that starts.
 * @returns True when the file holds the page history of a group, and false for a file that holds none.
 * @internal
 */
export async function keepsPageHistory(engine: ReplicationEngine): Promise<boolean> {
  const { host, writerConn } = engine
  if (!host || !(await selectTableExists(writerConn, PAGE_COMMITS_TABLE))) return false
  const config = engine.config.coordinator
  const installation = pageGroups.get(engine)?.installation
  if (!config || !installation) return true
  const latest = await selectPageCommit(writerConn)
  if (!latest || latest.commitId !== (await selectMetaValue(writerConn, PAGE_BASE))) return true
  if (latest.commitId !== (await installation.unfinishedCreation(config.clusterId))) return true
  const state = await config.coordinator.getReplicationGroupState(config.clusterId, config.groupId)
  if (state?.pageSnapshotId === latest.commitId) {
    await installation.finishCreation(latest.commitId)
    return true
  }
  if (state && state.featureLevel >= PAGE_FEATURE_LEVEL && !state.pageSnapshotId) return true
  await removeBase(engine, installation)
  return false
}

/**
 * Opens the recorded group or asks the first primary to create it. When the operator selects no feature level, the
 * primary creates the group at the level that {@link newGroupLevel} returns, and warns when the group replicates rows.
 * @param engine - The database that joins the group.
 * @param config - The group's coordinator and voters.
 * @param installed - Whether the database already holds a page history.
 * @returns The coordinator's decision, or null while a hosted replica waits for its primary.
 * @throws ReplicationError when the database holds a page history and the group replicates rows, when the database
 * holds the page history of an unrecorded group and the operator selects no feature level, and when the operator
 * selects a level with page replication for a node or a database that cannot replicate pages.
 * @throws CoordinatorError when the coordinator holds no group and this node cannot create one.
 * @internal
 */
export async function openReplicationGroup(
  engine: ReplicationEngine,
  config: CoordinatorModeConfig,
  installed: boolean,
): Promise<OpenedGroup | null> {
  const host = engine.host
  const createsAsPrimary = engine.config.topology.role === 'primary'
  const existing = await config.coordinator.getReplicationGroupState(config.clusterId, config.groupId)
  if (existing || !host || !createsAsPrimary) {
    const level = existing?.featureLevel ?? ROW_EXPIRY_FEATURE_LEVEL
    if (existing) assertSupportedFeatureLevel(engine, existing)
    assertKeepsPages(installed, level)
    if (!installed) await watchTables(engine, level)
    if (existing) return { state: existing, created: false }
    if (host) return null
    const opened = await createGroup(engine, config, level)
    if (opened.state) return { state: opened.state, created: opened.created }
    throw new CoordinatorError(`Replication group '${config.groupId}' is not registered`)
  }

  const pages = pageGroups.get(engine)
  const selected = pages?.creationLevel
  if (installed && selected === undefined)
    throw new ReplicationError(
      `The database holds the page history of a replication group, but the coordinator has no record of group '${config.groupId}' in cluster '${config.clusterId}'. Check both IDs and the coordinator's key prefix. If you want to create this group from the database, set featureLevel: ${COMPACT_VERSIONS_FEATURE_LEVEL} in the group's settings`,
    )
  if (selected !== undefined && selected >= PAGE_FEATURE_LEVEL) {
    assertCreatesPages(engine, config.groupId, selected)
    await sessionsBelowPages(engine, host)
  }
  for (let attempt = 1; ; attempt++) {
    const chosen = selected === undefined ? await newGroupLevel(engine, host) : undefined
    const level = chosen?.level ?? selected ?? ROW_EXPIRY_FEATURE_LEVEL
    assertKeepsPages(installed, level)
    if (!installed) await watchTables(engine, level)
    let opened: CreateReplicationGroupStateResult
    try {
      opened = await createGroup(engine, config, level)
    } catch (error) {
      if (!(error instanceof OlderSessionError)) throw error
      if (!installed && pages) await removeBase(engine, pages.installation)
      if (!chosen || attempt === CREATION_ATTEMPTS) throw error
      continue
    }
    const { state, created } = opened
    if (!state) throw new CoordinatorError(`Replication group '${config.groupId}' is not registered`)
    if (created && chosen && level < PAGE_FEATURE_LEVEL) warnOfRowReplication(engine, config.groupId, chosen)
    if (!created && level >= PAGE_FEATURE_LEVEL && state.featureLevel < PAGE_FEATURE_LEVEL) {
      assertKeepsPages(installed, state.featureLevel)
      if (pages) await removeBase(engine, pages.installation)
      await watchTables(engine, state.featureLevel)
    }
    return { state, created }
  }
}
