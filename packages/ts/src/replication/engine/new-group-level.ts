import { emitWarning } from 'node:process'
import { setTimeout as delay } from 'node:timers/promises'
import {
  COMPACT_VERSIONS_FEATURE_LEVEL,
  PAGE_FEATURE_LEVEL,
  ROW_EXPIRY_FEATURE_LEVEL,
} from '../coordinator/group-rules.js'
import { hasUncheckedDriver, olderHostedSessions } from '../coordinator/page-upgrade.js'
import type { CoordinatorNodeSession } from '../coordinator/types.js'
import type { NodeSession } from '../node/node-session.js'
import type { ReplicationEngine } from './engine.js'
import { isDatabaseFilePath, PAGE_REQUIREMENTS, supportedGroupLevel } from './group-state-version.js'

const DRIVER_CHECK_WAIT_MS = 3_000
const DRIVER_CHECK_POLL_MS = 100

/**
 * Holds the feature level for a new group, and the live sessions that keep the group below page replication.
 *
 * @internal
 */
export interface NewGroupLevel {
  level: number
  older: CoordinatorNodeSession[]
}

/**
 * Finds the live shared nodes in a cluster that register a level below page replication. While every one of them has yet
 * to check the driver of its databases, the function waits up to 3 seconds for their final levels.
 *
 * @param engine - The engine of the first primary.
 * @param host - The session of the shared node that hosts the engine.
 * @returns Every live session in the cluster, and those that register a level below 6.
 * @internal
 */
export async function sessionsBelowPages(
  engine: ReplicationEngine,
  host: NodeSession,
): Promise<{ sessions: CoordinatorNodeSession[]; older: CoordinatorNodeSession[] }> {
  const deadline = performance.now() + DRIVER_CHECK_WAIT_MS
  for (;;) {
    const sessions = [...(await host.store.list('nodes/')).sessions.values()]
    const older = olderHostedSessions(sessions)
    if (older.length === 0 || !older.every(hasUncheckedDriver)) return { sessions, older }
    if (!engine.running || performance.now() >= deadline) return { sessions, older }
    await delay(DRIVER_CHECK_POLL_MS)
  }
}

/**
 * Chooses the feature level of a new group for which the operator selected none. The group replicates pages when this
 * node, its database, and every shared node with a live session in the cluster support it. It keeps one version for
 * each row when every one of those nodes supports that too.
 *
 * @param engine - The engine of the first primary.
 * @param host - The session of the shared node that hosts the engine.
 * @returns Level 7 or 6, or level 5 with the sessions that support less than level 6.
 * @internal
 */
export async function newGroupLevel(engine: ReplicationEngine, host: NodeSession): Promise<NewGroupLevel> {
  const supported = Math.min(supportedGroupLevel(engine), COMPACT_VERSIONS_FEATURE_LEVEL)
  if (supported < PAGE_FEATURE_LEVEL)
    return { level: supported, older: olderHostedSessions((await host.store.list('nodes/')).sessions.values()) }
  const { sessions, older } = await sessionsBelowPages(engine, host)
  if (older.length > 0) return { level: ROW_EXPIRY_FEATURE_LEVEL, older }
  return { level: olderHostedSessions(sessions, supported).length > 0 ? PAGE_FEATURE_LEVEL : supported, older }
}

/**
 * Warns the operator that Sirannon created a group with row replication, and states how the group can gain page
 * replication.
 *
 * @param engine - The engine of the first primary.
 * @param groupId - The new group.
 * @param chosen - The level that {@link newGroupLevel} returned.
 * @internal
 */
export function warnOfRowReplication(engine: ReplicationEngine, groupId: string, chosen: NewGroupLevel): void {
  const created = `Sirannon created replication group '${groupId}' at feature level ${chosen.level}, which replicates rows, because`
  const raise = `call raiseFeatureLevel to raise the group to level ${PAGE_FEATURE_LEVEL}`
  const unchecked = chosen.older.filter(hasUncheckedDriver).map(session => `'${session.nodeId}'`)
  const lacking = chosen.older
    .filter(session => !hasUncheckedDriver(session))
    .map(session => `'${session.nodeId}' (level ${session.featureLevel})`)
  if (chosen.older.length === 0 && engine.host && engine.host.featureLevel < PAGE_FEATURE_LEVEL)
    lacking.push(`'${engine.nodeId}' (level ${engine.host.featureLevel})`)
  const messages: string[] = []
  if (lacking.length > 0)
    messages.push(
      `${created} these nodes cannot replicate pages: ${lacking.join(', ')}. Page replication needs this node's release of Sirannon on each of them, together with ${PAGE_REQUIREMENTS}. Once every node has both, ${raise}.`,
    )
  if (unchecked.length > 0)
    messages.push(
      `${created} these nodes have no 'driver' in their ReplicationNode options and have attached no database: ${unchecked.join(', ')}. Set 'driver' on each of them so that Sirannon can check it when the node starts. Once every node supports level ${PAGE_FEATURE_LEVEL}, ${raise}.`,
    )
  if (!isDatabaseFilePath(engine.database.path))
    messages.push(
      `${created} its database has no file on disk. Page replication needs a database that you open from a file path.`,
    )
  for (const message of messages) emitWarning(message, { type: 'SirannonWarning', code: 'SIRANNON_ROW_REPLICATION' })
}
