import { randomUUID } from 'node:crypto'
import { maxChangeBytes } from '../../core/sync/change-bytes.js'
import {
  prepareInsertAppliedChange,
  setForeignKeysEnabled,
  upsertPeerAckedSeq,
  upsertSyncMeta,
} from '../../core/system-catalog/index.js'
import { ROW_EXPIRY_FEATURE_LEVEL } from '../coordinator/group-rules.js'
import { SyncError, TransportError } from '../errors.js'
import type { SyncAck, SyncBatch, SyncComplete } from '../types.js'
import { receiveTablePage } from './copy-table.js'
import type { ReplicationEngine } from './engine.js'
import { handleHistoryAnswer, handleHistoryCopyBatch, recordCopiedHistory } from './history-anchor.js'
import { isLocalNodeMember, markRepairingBeforeCopy } from './local-membership.js'
import { reportEngineError } from './report-error.js'
import { EXPIRY_RULES_COPY_PAGE, ExpiryRulesCopy } from './sync-expiry-rules.js'
import { copyPageChecksum, MIGRATION_COPY_PAGE, MigrationCopy } from './sync-migrations.js'
import { reportSnapshotPosition, SyncRecovery } from './sync-recovery.js'
import { applySyncSchema, createSyncedTriggers } from './sync-schema.js'
import { copiedTables, copyMatchesManifests, isCopyHistoryPage } from './sync-verification.js'

/**
 * Copies a source node's tables onto a joining node through a first sync, then marks the node ready once its catch-up
 * lag falls within the configured limit or the catch-up deadline passes.
 *
 * @internal
 */
export class SyncJoiner {
  private catchUpCheckTimer: ReturnType<typeof setInterval> | null = null
  private readonly recovery: SyncRecovery
  private heldTriggers: string[] = []
  private migrations?: MigrationCopy
  private expiryRules?: ExpiryRulesCopy
  private schemaReceived = false

  constructor(private readonly engine: ReplicationEngine) {
    this.recovery = new SyncRecovery(engine, () => {
      this.retryInitiateSync()
    })
  }

  async initiateSync(): Promise<void> {
    const engine = this.engine
    if (engine.syncState.phase !== 'pending') return
    if (!engine.tracker) {
      throw new SyncError('Initial sync requires a ChangeTracker in ReplicationConfig')
    }

    const peers = engine.config.transport.peers()
    let sourcePeerId: string | null = engine.isCoordinatorMode() ? engine.getCurrentPrimaryPeerId() : null

    if (engine.isCoordinatorMode() && (sourcePeerId === null || !isLocalNodeMember(engine))) {
      return
    }

    if (sourcePeerId === null) {
      for (const [peerId, info] of peers) {
        if (info.role === 'primary') {
          sourcePeerId = peerId
          break
        }
      }
    }

    if (sourcePeerId === null) {
      for (const [peerId] of peers) {
        sourcePeerId = peerId
        break
      }
    }

    if (sourcePeerId === null) {
      return
    }

    engine.syncState.phase = 'syncing'
    engine.syncState.sourcePeerId = sourcePeerId
    engine.syncState.startedAt = Date.now()
    engine.syncState.error = null
    const requestId = randomUUID()
    this.recovery.beginRequest(requestId, sourcePeerId)

    try {
      await markRepairingBeforeCopy(engine)
      if (!this.recovery.awaits(requestId)) return
      const savedState = await engine.log.getSyncState()
      if (!this.recovery.awaits(requestId)) return
      this.migrations = (engine.coordinatorState?.featureLevel ?? 0) >= 4 ? new MigrationCopy() : undefined
      const coordinated = engine.isCoordinatorMode()
      this.expiryRules =
        !coordinated || (engine.coordinatorState?.featureLevel ?? 0) >= ROW_EXPIRY_FEATURE_LEVEL
          ? new ExpiryRulesCopy(engine.database.rowExpiryEnabled, coordinated)
          : undefined
      this.schemaReceived = false
      this.heldTriggers = []
      engine.expectedBatchIndex.clear()
      const completedTables = this.migrations || savedState.phase === 'pending' ? [] : savedState.completedTables
      engine.syncState.completedTables = [...completedTables]
      engine.syncTableDigests.clear()
      await engine.log.setSyncMeta('syncing', undefined, sourcePeerId, requestId)
      if (!this.recovery.awaits(requestId)) return
      await engine.config.transport.requestSync(
        sourcePeerId,
        engine.decorate({
          requestId,
          joinerNodeId: engine.nodeId,
          completedTables,
          supportsStreamVerification: true,
        }),
      )
      this.recovery.markRequestSent(requestId)
    } catch (err: unknown) {
      const wrappedErr = err instanceof Error ? err : new Error(String(err))
      if (!this.recovery.awaits(requestId) && wrappedErr instanceof TransportError) return
      if (!this.recovery.awaits(requestId)) throw wrappedErr
      this.recovery.markRequestFailed()
      if (engine.syncState.phase === 'syncing' && engine.syncState.sourcePeerId === sourcePeerId) {
        engine.syncState.phase = 'pending'
        engine.syncState.sourcePeerId = null
        engine.syncState.startedAt = null
        engine.syncState.error = wrappedErr.message
        try {
          await engine.log.setSyncMeta('pending')
        } catch (rollbackErr: unknown) {
          const wrappedRollbackErr = rollbackErr instanceof Error ? rollbackErr : new Error(String(rollbackErr))
          engine.emitError({
            error: wrappedRollbackErr,
            operation: 'sync-request-state-rollback',
            peerId: sourcePeerId,
            recoverable: false,
          })
        }
      }
      if (engine.host && wrappedErr instanceof TransportError)
        return reportEngineError(engine, wrappedErr, 'sync-initiation', true)
      throw wrappedErr
    }
  }

  async handleSyncBatchReceived(batch: SyncBatch, fromPeerId: string): Promise<void> {
    const engine = this.engine
    if (await handleHistoryCopyBatch(engine, batch.requestId)) return
    if (engine.syncState.phase !== 'syncing') return
    if (fromPeerId !== engine.syncState.sourcePeerId) return

    if (!this.recovery.awaits(batch.requestId)) return
    this.recovery.noteSourceResponded(batch.requestId)

    if (!engine.tracker) {
      throw new SyncError('Initial sync requires a ChangeTracker in ReplicationConfig')
    }

    const expectedIndex = engine.expectedBatchIndex.get(batch.table) ?? 0
    if (batch.batchIndex !== expectedIndex) {
      await this.sendSyncAck(fromPeerId, {
        requestId: batch.requestId,
        joinerNodeId: engine.nodeId,
        table: batch.table,
        batchIndex: batch.batchIndex,
        success: false,
        error: `Out of order batch: expected ${expectedIndex}, got ${batch.batchIndex}`,
      })
      return
    }
    engine.expectedBatchIndex.set(batch.table, expectedIndex + 1)

    try {
      if (batch.table === '__schema__') {
        if (typeof batch.totalTables === 'number' && Number.isInteger(batch.totalTables) && batch.totalTables >= 0) {
          engine.syncState.totalTables = batch.totalTables
        }
        if (this.schemaReceived || (this.migrations && (!batch.isLastBatchForTable || batch.rows.length > 0)))
          throw new SyncError('Invalid schema page')
        if (copyPageChecksum(batch.schema ?? []) !== batch.checksum)
          throw new SyncError('The schema snapshot checksum does not match')
        this.heldTriggers = await applySyncSchema(engine, batch.schema ?? [])
        this.schemaReceived = true

        await this.sendSyncAck(fromPeerId, {
          requestId: batch.requestId,
          joinerNodeId: engine.nodeId,
          table: batch.table,
          batchIndex: batch.batchIndex,
          success: true,
        })
        return
      }

      const migrations = this.migrations
      if (migrations && !this.schemaReceived) throw new SyncError('The schema must precede the migration history')
      if (migrations && batch.table === MIGRATION_COPY_PAGE) {
        await migrations.stage(engine.writerConn, batch, maxChangeBytes(engine.config.maxChangeBytes))
      } else if (this.expiryRules && batch.table === EXPIRY_RULES_COPY_PAGE) {
        if (migrations && !migrations.complete)
          throw new SyncError('The migration history must precede the expiry rules')
        this.expiryRules.stage(batch)
      } else {
        if (migrations && (!migrations.complete || this.expiryRules?.complete === false))
          throw new SyncError('The migration history and the expiry rules must precede the user tables')
        if (migrations && engine.syncState.completedTables.includes(batch.table))
          throw new SyncError('The table has already completed its copy')
        await receiveTablePage(engine, batch)
      }

      await this.sendSyncAck(fromPeerId, {
        requestId: batch.requestId,
        joinerNodeId: engine.nodeId,
        table: batch.table,
        batchIndex: batch.batchIndex,
        success: true,
      })
    } catch (err) {
      const wrappedErr = err instanceof Error ? err : new Error(String(err))
      engine.emitError({ error: wrappedErr, operation: 'sync-batch-processing', peerId: fromPeerId, recoverable: true })
      await this.sendSyncAck(fromPeerId, {
        requestId: batch.requestId,
        joinerNodeId: engine.nodeId,
        table: batch.table,
        batchIndex: batch.batchIndex,
        success: false,
        error: wrappedErr.message,
      }).catch((ackErr: unknown) => {
        const ackWrapped = ackErr instanceof Error ? ackErr : new Error(String(ackErr))
        engine.emitError({ error: ackWrapped, operation: 'sync-ack-send', peerId: fromPeerId, recoverable: true })
      })
    }
  }

  async handleSyncCompleteReceived(complete: SyncComplete, fromPeerId: string): Promise<void> {
    const engine = this.engine
    if (await handleHistoryAnswer(engine, complete, fromPeerId)) return
    if (engine.syncState.phase !== 'syncing') return
    if (fromPeerId !== engine.syncState.sourcePeerId) return

    if (!engine.tracker) {
      throw new SyncError('Initial sync requires a ChangeTracker in ReplicationConfig')
    }
    if (!this.recovery.takeCompletedRequest(complete.requestId)) return

    try {
      await setForeignKeysEnabled(engine.writerConn, true)

      if (!(await copyMatchesManifests(engine, complete, this.migrations, this.expiryRules))) {
        await engine.log.wipeTables(engine.writerConn, copiedTables(engine), engine.tracker)
        engine.syncState.phase = 'pending'
        engine.syncState.completedTables = []
        engine.expectedBatchIndex.clear()
        engine.syncTableDigests.clear()
        await engine.log.setSyncMeta('pending')
        await this.initiateSync()
        return
      }
      engine.syncTableDigests.clear()
      const tracker = engine.tracker
      const undo: Array<() => void> = []
      try {
        await recordCopiedHistory(engine, complete, fromPeerId, async tx => {
          for (const manifest of complete.manifests) {
            if ((this.migrations || this.expiryRules) && isCopyHistoryPage(manifest.table)) continue
            undo.push(await tracker.watchCreatedTable(tx, manifest.table))
          }
          await createSyncedTriggers(tx, this.heldTriggers)
          await this.migrations?.install(tx)
          await this.expiryRules?.install(tx)
          const now = Date.now() / 1000
          await upsertPeerAckedSeq(tx, fromPeerId, complete.snapshotSeq, now)
          await (await prepareInsertAppliedChange(tx)).run(fromPeerId, complete.snapshotSeq.toString(), now)
          await upsertSyncMeta(tx, {
            status: 'catching-up',
            snapshotSeq: complete.snapshotSeq,
            sourcePeerId: fromPeerId,
            startedAt: null,
            requestId: complete.requestId,
          })
        })
      } catch (error) {
        for (const revert of undo.reverse()) revert()
        throw error
      }
      this.heldTriggers = []

      const previousApplied = engine.appliedSeqByPeer.get(fromPeerId) ?? 0n
      if (engine.isCoordinatorMode() || complete.snapshotSeq > previousApplied) {
        engine.appliedSeqByPeer.set(fromPeerId, complete.snapshotSeq)
      }

      engine.syncState.phase = 'catching-up'
      engine.syncState.snapshotSeq = complete.snapshotSeq
      if (!engine.running) return
      if (!engine.isCoordinatorMode() || engine.coordinatorState?.primaryTerm === complete.primaryTerm)
        await reportSnapshotPosition(engine, fromPeerId, complete.snapshotSeq)
      if (!engine.running) return
      engine.senderLoop.start()
      this.startCatchUpCheck()
    } catch (error) {
      try {
        await setForeignKeysEnabled(engine.writerConn, true)
      } catch (pragmaErr: unknown) {
        const wrappedErr = pragmaErr instanceof Error ? pragmaErr : new Error(String(pragmaErr))
        engine.emitError({ error: wrappedErr, operation: 'sync-complete-pragma-restore', recoverable: false })
      }
      engine.emitError({
        error: error instanceof Error ? error : new SyncError(String(error)),
        operation: 'sync-complete-handling',
        recoverable: false,
      })
      if (engine.running) this.recovery.handleCopyFailure(error)
    }
  }

  startCatchUpCheck(): void {
    this.stopCatchUpCheck()
    const engine = this.engine
    const catchUpStartedAt = Date.now()
    this.catchUpCheckTimer = setInterval(async () => {
      if (engine.syncState.phase !== 'catching-up') {
        this.stopCatchUpCheck()
        return
      }

      if (Date.now() - catchUpStartedAt > engine.catchUpDeadlineMs) {
        await this.finishCatchUpAsReady()
        return
      }

      const sourcePeerId = engine.syncState.sourcePeerId
      if (!sourcePeerId) return

      if (engine.highestSourceSeqSeen === 0n) {
        const snapshotSeq = engine.syncState.snapshotSeq ?? 0n
        if (snapshotSeq === 0n) {
          await this.finishCatchUpAsReady()
          return
        }
        const localSeq = await engine.log.getLocalSeq()
        if (localSeq === 0n) {
          await this.finishCatchUpAsReady()
          return
        }
        return
      }

      const appliedSeq = await engine.log.getLastAppliedSeq(sourcePeerId)
      const lag = engine.highestSourceSeqSeen - appliedSeq
      if (lag <= BigInt(engine.maxSyncLagBeforeReady)) {
        await this.finishCatchUpAsReady()
      }
    }, engine.batchIntervalMs * 2)
  }

  private stopCatchUpCheck(): void {
    if (this.catchUpCheckTimer) {
      clearInterval(this.catchUpCheckTimer)
      this.catchUpCheckTimer = null
    }
  }

  stopTimers(): void {
    this.stopCatchUpCheck()
    this.recovery.stop()
  }

  sourceDisconnected(): boolean {
    return this.engine.running && this.recovery.markRequestFailed()
  }

  isSourceRejection(ack: SyncAck, fromPeerId: string): boolean {
    return this.recovery.isSourceRejection(ack, fromPeerId)
  }

  handleSourceRejection(ack: SyncAck, fromPeerId: string): void {
    this.recovery.handleSourceRejection(ack, fromPeerId)
  }

  private retryInitiateSync(): void {
    if (!this.engine.running) return
    this.initiateSync().catch((err: unknown) => {
      const wrappedErr = err instanceof Error ? err : new Error(String(err))
      this.engine.emitError({ error: wrappedErr, operation: 'sync-retry', recoverable: true })
    })
  }

  private async sendSyncAck(peerId: string, ack: SyncAck): Promise<void> {
    await this.engine.config.transport.sendSyncAck(peerId, this.engine.decorate(ack))
    this.recovery.noteAcknowledged(ack.requestId)
  }

  private async finishCatchUpAsReady(): Promise<void> {
    const engine = this.engine
    await engine.log.setSyncMeta('ready')
    engine.syncState.phase = 'ready'
    this.recovery.markSyncReady()
    this.stopCatchUpCheck()
    await engine
      .markCoordinatorSyncReady()
      .catch((err: unknown) => reportEngineError(engine, err, 'coordinator-sync-ready', true))
  }
}
