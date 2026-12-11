import { maxChangeBytes } from '../../core/sync/change-bytes.js'
import { ReplicationLog } from '../log.js'
import type { ReplicationEngine } from './engine.js'

export function createEngineLog(engine: ReplicationEngine): ReplicationLog {
  return new ReplicationLog(
    engine.writerConn,
    engine.nodeId,
    engine.hlc,
    {
      tracker: engine.tracker,
      groupReplicationWrites: !engine.config.conflictResolvers && !engine.config.defaultConflictResolver,
      appliedSchemaChanges: engine.config.coordinator ? 'logged' : 'unlogged',
      triggerGuards: 'received',
      rowExpiry: engine.database.rowExpiryEnabled,
      watchCreated: () => !engine.isCoordinatorMode() || (engine.coordinatorState?.featureLevel ?? 0) >= 4,
    },
    maxChangeBytes(engine.config.maxChangeBytes),
  )
}
