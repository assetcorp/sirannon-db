import type { Database } from '../../core/database.js'
import { readsPages } from '../../core/driver/pages.js'
import type { SQLiteDriver } from '../../core/driver/types.js'
import { PAGE_FEATURE_LEVEL, ROW_EXPIRY_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import type { RegisterNodeSessionInput } from '../coordinator/types.js'
import { DEFAULT_COORDINATOR_SESSION_TTL_MS } from '../engine/constants.js'
import { ReplicationError } from '../errors.js'
import type { NodeSession } from './node-session.js'
import type { ReplicationNodeOptions } from './options.js'

const pageSupport = new WeakMap<SQLiteDriver, Promise<boolean>>()
const settledSessions = new WeakMap<NodeSession, Promise<void>>()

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

async function hostedFeatureLevel(driver: SQLiteDriver): Promise<5 | 6> {
  return (await supportsPages(driver)) ? PAGE_FEATURE_LEVEL : ROW_EXPIRY_FEATURE_LEVEL
}

/**
 * Returns the session that a node registers for every group that it hosts. A node without a driver in its settings
 * registers level 6 until {@link settleFeatureLevel} checks the driver of its databases.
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
    featureLevel: config.driver ? await hostedFeatureLevel(config.driver) : PAGE_FEATURE_LEVEL,
    compatibility: config.compatibility,
  }
}

/**
 * Registers the feature level that a driver supports as the level of a node's session. The first driver settles the
 * level for the life of the session, and a call that fails leaves the level to the next call.
 *
 * @param session - The node's session.
 * @param driver - The driver from the node's settings, or otherwise the driver that opens the node's databases.
 * @returns A promise that settles once the coordinator stores the level.
 * @throws The driver's error when it cannot open an in-memory database, and CoordinatorError when the coordinator
 * cannot store the level.
 * @internal
 */
export function settleFeatureLevel(session: NodeSession, driver: SQLiteDriver): Promise<void> {
  const known = settledSessions.get(session)
  if (known) return known
  const settling = hostedFeatureLevel(driver).then(level => session.supportFeatureLevel(level))
  settledSessions.set(session, settling)
  settling.catch(() => {
    if (settledSessions.get(session) === settling) settledSessions.delete(session)
  })
  return settling
}

/**
 * Settles the node's feature level, and refuses a database that cannot read and install pages on a node that registers
 * page replication.
 *
 * @param db - The database to attach.
 * @param session - The node's session.
 * @param driver - The driver from the node's settings. Omit it to settle the level with the database's driver.
 * @returns A promise that settles once the database's driver passes the check.
 * @throws ReplicationError with `REPLICATION_ERROR` when the node supports level 6 and the database's driver lacks
 * Sirannon SQLite.
 * @internal
 */
export async function assertHostsPages(
  db: Database,
  session: NodeSession,
  driver: SQLiteDriver = db.fileDriver,
): Promise<void> {
  await settleFeatureLevel(session, driver)
  if (session.featureLevel < PAGE_FEATURE_LEVEL || (await supportsPages(db.fileDriver))) return
  throw new ReplicationError(
    'This node supports page replication, so every database that it hosts needs Sirannon SQLite',
  )
}
