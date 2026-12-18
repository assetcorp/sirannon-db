import type { Database } from '../../core/database.js'
import { readsPages } from '../../core/driver/pages.js'
import type { SQLiteDriver } from '../../core/driver/types.js'
import { PAGE_FEATURE_LEVEL, ROW_EXPIRY_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import type { RegisterNodeSessionInput } from '../coordinator/types.js'
import { DEFAULT_COORDINATOR_SESSION_TTL_MS } from '../engine/constants.js'
import { ReplicationError } from '../errors.js'
import type { ReplicationNodeOptions } from './options.js'

const pageSupport = new WeakMap<SQLiteDriver, Promise<boolean>>()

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

/**
 * Returns the highest group feature level that a node supports with its driver.
 *
 * @param driver - The driver that opens the node's databases, or undefined when the node has none to check.
 * @returns Level 6 when the driver loads Sirannon SQLite, and level 5 otherwise.
 * @throws The driver's error when it cannot open an in-memory database.
 * @internal
 */
export async function hostedFeatureLevel(driver: SQLiteDriver | undefined): Promise<5 | 6> {
  return driver && (await supportsPages(driver)) ? PAGE_FEATURE_LEVEL : ROW_EXPIRY_FEATURE_LEVEL
}

/**
 * Returns the session that a node registers for every group that it hosts.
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
    featureLevel: await hostedFeatureLevel(config.driver),
    compatibility: config.compatibility,
  }
}

/**
 * Refuses a database that cannot read and install pages on a node that registers page replication.
 *
 * @param db - The database to attach.
 * @param config - The node's settings.
 * @returns A promise that settles once the database's driver passes the check.
 * @throws ReplicationError with `REPLICATION_ERROR` when the node supports level 6 and the database's driver lacks
 * Sirannon SQLite.
 * @internal
 */
export async function assertHostsPages(db: Database, config: ReplicationNodeOptions): Promise<void> {
  if ((await hostedFeatureLevel(config.driver)) < PAGE_FEATURE_LEVEL || (await supportsPages(db.fileDriver))) return
  throw new ReplicationError(
    'This node supports page replication, so every database that it hosts needs Sirannon SQLite',
  )
}
