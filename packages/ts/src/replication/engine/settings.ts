import type { ReplicationConfig } from '../types.js'
import {
  DEFAULT_ACK_TIMEOUT_MS,
  DEFAULT_BATCH_INTERVAL_MS,
  DEFAULT_BATCH_SIZE,
  DEFAULT_CATCH_UP_DEADLINE_MS,
  DEFAULT_MAX_BATCH_CHANGES,
  DEFAULT_MAX_CLOCK_DRIFT_MS,
  DEFAULT_MAX_COMPACTION_BYTES_PER_SECOND,
  DEFAULT_MAX_CONCURRENT_SYNCS,
  DEFAULT_MAX_PENDING_BATCHES,
  DEFAULT_MAX_SYNC_DURATION_MS,
  DEFAULT_MAX_SYNC_LAG_BEFORE_READY,
  DEFAULT_SYNC_ACK_TIMEOUT_MS,
  DEFAULT_SYNC_BATCH_SIZE,
} from './constants.js'

/**
 * The batching, acknowledgement, and first-sync settings of one replication engine, with each default applied.
 *
 * @internal
 */
export interface EngineSettings {
  batchSize: number
  batchIntervalMs: number
  maxClockDriftMs: number
  maxPendingBatches: number
  maxBatchChanges: number
  ackTimeoutMs: number
  initialSync: boolean
  syncBatchSize: number
  maxConcurrentSyncs: number
  maxSyncDurationMs: number
  maxSyncLagBeforeReady: number
  syncAckTimeoutMs: number
  catchUpDeadlineMs: number
  maxCopyBytesPerSecond: number | undefined
  maxCompactionBytesPerSecond: number
}

function bytesPerSecond(name: string, value: number | undefined): number | undefined {
  if (value === undefined) return undefined
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1)
    throw new RangeError(`${name} must be a whole number of bytes per second from 1`)
  return value
}

/**
 * Returns the engine's settings from its configuration, with the default for each setting that the caller left out.
 *
 * @param config - The replication configuration.
 * @returns The settings.
 * @internal
 */
export function engineSettings(config: ReplicationConfig): EngineSettings {
  const settings = {
    batchSize: config.batchSize ?? DEFAULT_BATCH_SIZE,
    batchIntervalMs: config.batchIntervalMs ?? DEFAULT_BATCH_INTERVAL_MS,
    maxClockDriftMs: config.maxClockDriftMs ?? DEFAULT_MAX_CLOCK_DRIFT_MS,
    maxPendingBatches: config.maxPendingBatches ?? DEFAULT_MAX_PENDING_BATCHES,
    maxBatchChanges: config.maxBatchChanges ?? DEFAULT_MAX_BATCH_CHANGES,
    ackTimeoutMs: config.ackTimeoutMs ?? DEFAULT_ACK_TIMEOUT_MS,
    initialSync: config.initialSync ?? true,
    syncBatchSize: config.syncBatchSize ?? DEFAULT_SYNC_BATCH_SIZE,
    maxConcurrentSyncs: config.maxConcurrentSyncs ?? DEFAULT_MAX_CONCURRENT_SYNCS,
    maxSyncDurationMs: config.maxSyncDurationMs ?? DEFAULT_MAX_SYNC_DURATION_MS,
    maxSyncLagBeforeReady: config.maxSyncLagBeforeReady ?? DEFAULT_MAX_SYNC_LAG_BEFORE_READY,
    syncAckTimeoutMs: config.syncAckTimeoutMs ?? DEFAULT_SYNC_ACK_TIMEOUT_MS,
    catchUpDeadlineMs: config.catchUpDeadlineMs ?? DEFAULT_CATCH_UP_DEADLINE_MS,
  }
  for (const [key, value] of Object.entries(settings)) {
    if (key === 'initialSync') continue
    const minimum = key === 'maxSyncLagBeforeReady' || key === 'maxClockDriftMs' || key === 'catchUpDeadlineMs' ? 0 : 1
    if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < minimum || value > 2_147_483_647)
      throw new RangeError(`${key} must be a whole number between ${minimum} and 2147483647`)
  }
  return {
    ...settings,
    maxCopyBytesPerSecond: bytesPerSecond('maxCopyBytesPerSecond', config.maxCopyBytesPerSecond),
    maxCompactionBytesPerSecond:
      bytesPerSecond('maxCompactionBytesPerSecond', config.maxCompactionBytesPerSecond) ??
      DEFAULT_MAX_COMPACTION_BYTES_PER_SECOND,
  }
}
