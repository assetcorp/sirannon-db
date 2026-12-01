import { maxChangeBytes } from '../../core/sync/change-bytes.js'
import { ReplicationLog } from '../log.js'
import type { ReplicationEngine } from './engine.js'

/** Opens the change log with the group's schema capture and change size settings.
 * @param engine - The group that owns the writer.
 * @returns The group's change log.
 * @internal
 */
export function createEngineLog(engine: ReplicationEngine): ReplicationLog {
  return new ReplicationLog(
    engine.writerConn,
    engine.nodeId,
    engine.hlc,
    {
      tracker: engine.tracker,
      appliedSchemaChanges: engine.config.coordinator ? 'logged' : 'unlogged',
      triggerGuards: 'received',
      watchCreated: () => !engine.isCoordinatorMode() || (engine.coordinatorState?.featureLevel ?? 0) >= 4,
    },
    maxChangeBytes(engine.config.maxChangeBytes),
  )
}
