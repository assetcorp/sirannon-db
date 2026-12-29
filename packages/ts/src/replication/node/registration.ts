import type { Database } from '../../core/database.js'
import { readsPages } from '../../core/driver/pages.js'
import type { SQLiteDriver } from '../../core/driver/types.js'
import type { ClusterRecords } from '../coordinator/cluster-records.js'
import {
  COMPACT_VERSIONS_FEATURE_LEVEL,
  isGroupMember,
  PAGE_FEATURE_LEVEL,
  ROW_EXPIRY_FEATURE_LEVEL,
} from '../coordinator/group-rules.js'
import { UNCHECKED_DRIVER } from '../coordinator/page-upgrade.js'
import type { RegisterNodeSessionInput } from '../coordinator/types.js'
import { DEFAULT_COORDINATOR_SESSION_TTL_MS } from '../engine/constants.js'
import { ReplicationError } from '../errors.js'
import type { NodeSession } from './node-session.js'
import type { ReplicationNodeOptions } from './options.js'

const pageSupport = new WeakMap<SQLiteDriver, Promise<boolean>>()
const settledSessions = new WeakSet<NodeSession>()
const levelChanges = new WeakMap<NodeSession, Promise<unknown>>()

interface HostedNode extends Pick<ReplicationNodeOptions, 'driver' | 'nodeId'> {
  attached: (groupId: string) => boolean
}

async function openAndCheckPages(driver: SQLiteDriver): Promise<boolean> {
  const connection = await driver.open(':memory:')
  try {
    return readsPages(connection)
  } finally {
    await connection.close()
  }
}

function supportsPages(driver: SQLiteDriver): Promise<boolean> {
  const known = pageSupport.get(driver)
  if (known) return known
  const checking = openAndCheckPages(driver)
  pageSupport.set(driver, checking)
  checking.catch(() => {
    if (pageSupport.get(driver) === checking) pageSupport.delete(driver)
  })
  return checking
}

async function hostedFeatureLevel(driver: SQLiteDriver): Promise<5 | 7> {
  return (await supportsPages(driver)) ? COMPACT_VERSIONS_FEATURE_LEVEL : ROW_EXPIRY_FEATURE_LEVEL
}

/**
 * Returns the session that a node registers for every group that it hosts. A node without a driver in its settings
 * registers level 5 with the mark {@link UNCHECKED_DRIVER} until {@link settleFeatureLevel} checks the driver of its
 * databases.
 *
 * @param config - The node's settings.
 * @param port - The port on which the node accepts replication connections.
 * @returns The registration, at the highest feature level that the node's driver supports.
 * @throws The driver's error when it cannot open an in-memory database.
 * @internal
 */
export async function nodeRegistration(
  config: ReplicationNodeOptions,
  port: number,
): Promise<RegisterNodeSessionInput> {
  return {
    nodeId: config.nodeId,
    clusterId: config.clusterId,
    endpoint: config.endpoint,
    replicationEndpoint: config.replicationEndpoint ?? `${config.transport.host ?? '127.0.0.1'}:${port}`,
    ttlMs: config.sessionTtlMs ?? DEFAULT_COORDINATOR_SESSION_TTL_MS,
    groupIds: [],
    voting: true,
    dataBearing: true,
    ...(config.driver
      ? { featureLevel: await hostedFeatureLevel(config.driver) }
      : { featureLevel: ROW_EXPIRY_FEATURE_LEVEL, metadata: UNCHECKED_DRIVER }),
    compatibility: config.compatibility,
  }
}

function inTurn<T>(session: NodeSession, change: () => Promise<T>): Promise<T> {
  const turn = (levelChanges.get(session) ?? Promise.resolve()).then(change)
  levelChanges.set(
    session,
    turn.catch(() => undefined),
  )
  return turn
}

function hostsPages(records: ClusterRecords, { nodeId, attached }: HostedNode): boolean {
  return [...records.groups.values()].some(
    state => state.featureLevel >= PAGE_FEATURE_LEVEL && (isGroupMember(state, nodeId) || attached(state.groupId)),
  )
}

async function settle(session: NodeSession, driver: SQLiteDriver): Promise<void> {
  if (settledSessions.has(session)) return
  await session.supportFeatureLevel(await hostedFeatureLevel(driver))
  settledSessions.add(session)
}

/**
 * Registers the feature level that a node's driver supports as the level of its session. The first driver settles the
 * level, which {@link assertHostsPages} can lower later. The level stays open for the next call when this one fails.
 *
 * @param session - The node's session.
 * @param driver - The driver from the node's settings, or the driver that opens the node's databases when the settings
 * hold none.
 * @returns A promise that settles once the coordinator stores the level.
 * @throws The driver's error when it cannot open an in-memory database, and CoordinatorError when the coordinator
 * cannot store the level.
 * @internal
 */
export function settleFeatureLevel(session: NodeSession, driver: SQLiteDriver): Promise<void> {
  return inTurn(session, () => settle(session, driver))
}

async function acceptsDriver(session: NodeSession, node: HostedNode, driver: SQLiteDriver): Promise<boolean> {
  await settle(session, node.driver ?? driver)
  if (session.featureLevel < PAGE_FEATURE_LEVEL || (await supportsPages(driver))) return true
  if (node.driver || (session.records && hostsPages(session.records, node))) return false
  return session.lowerFeatureLevel(ROW_EXPIRY_FEATURE_LEVEL, async () => !hostsPages(await session.store.list(), node))
}

/**
 * Settles the node's feature level, and refuses a database that cannot read and install pages on a node that registers
 * page replication. When the node's settings hold no driver and the node hosts no group with page replication, the
 * function lowers the node to level 5 and accepts the database. A node that registers level 5 accepts every driver,
 * because its engine refuses each group at a higher level. Each session settles or lowers its level for one database at
 * a time, so that every database meets the final level.
 *
 * @param db - The database to attach.
 * @param session - The node's session.
 * @param node - The node's ID, its groups, and the driver from its settings. Without that driver, the database's driver
 * settles the level.
 * @returns A promise that settles once the node can host the database.
 * @throws ReplicationError with `REPLICATION_ERROR` when the database's driver lacks Sirannon SQLite, and either the
 * driver from the node's settings has it or the node registers level 6 and hosts a group with page replication.
 * @internal
 */
export async function assertHostsPages(db: Database, session: NodeSession, node: HostedNode): Promise<void> {
  if (await inTurn(session, () => acceptsDriver(session, node, db.fileDriver))) return
  throw new ReplicationError(
    `This node ${node.driver ? 'supports page replication' : 'hosts a group with page replication'}, so every database that it hosts needs Sirannon SQLite`,
  )
}
