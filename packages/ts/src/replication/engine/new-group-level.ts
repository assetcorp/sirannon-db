import { emitWarning } from 'node:process'
import { PAGE_FEATURE_LEVEL, ROW_EXPIRY_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import { olderHostedSessions } from '../coordinator/page-upgrade.js'
import type { CoordinatorNodeSession } from '../coordinator/types.js'
import type { NodeSession } from '../node/node-session.js'
import type { ReplicationEngine } from './engine.js'
import { isDatabaseFilePath, PAGE_REQUIREMENTS, supportedGroupLevel } from './group-state-version.js'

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
 * Chooses the feature level of a new group for which the operator selected none. The group replicates pages when this
 * node, its database, and every shared node with a live session in the cluster support it.
 *
 * @param engine - The engine of the first primary.
 * @param host - The session of the shared node that hosts the engine.
 * @returns Level 6, or level 5 with the sessions that support less than level 6.
 * @internal
 */
export async function newGroupLevel(engine: ReplicationEngine, host: NodeSession): Promise<NewGroupLevel> {
  const older = olderHostedSessions((await host.store.list('nodes/')).sessions.values())
  if (older.length > 0) return { level: ROW_EXPIRY_FEATURE_LEVEL, older }
  return { level: Math.min(supportedGroupLevel(engine), PAGE_FEATURE_LEVEL), older }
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
  const lacking = chosen.older.map(session => `'${session.nodeId}' (level ${session.featureLevel})`)
  if (lacking.length === 0 && engine.host && engine.host.featureLevel < PAGE_FEATURE_LEVEL)
    lacking.push(`'${engine.nodeId}' (level ${engine.host.featureLevel})`)
  const messages: string[] = []
  if (lacking.length > 0)
    messages.push(
      `${created} these nodes cannot replicate pages: ${lacking.join(', ')}. Page replication needs this node's release of Sirannon on each of them, together with ${PAGE_REQUIREMENTS}. Once every node has both, call raiseFeatureLevel to raise the group to level ${PAGE_FEATURE_LEVEL}.`,
    )
  if (!isDatabaseFilePath(engine.database.path))
    messages.push(
      `${created} its database has no file on disk. Page replication needs a database that you open from a file path.`,
    )
  for (const message of messages) emitWarning(message, { type: 'SirannonWarning', code: 'SIRANNON_ROW_REPLICATION' })
}
