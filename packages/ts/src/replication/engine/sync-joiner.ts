import { createHash, randomUUID } from 'node:crypto'
import { isReservedIdentifier } from '../../core/internal-tables.js'
import { prepareInsertAppliedChange, setForeignKeysEnabled } from '../../core/system-catalog/index.js'
import { SyncError } from '../errors.js'
import { canonicaliseForChecksum } from '../log.js'
import type { SyncAck, SyncBatch, SyncComplete } from '../types.js'
import { IDENTIFIER_RE } from './constants.js'
import type { ReplicationEngine } from './engine.js'
import { handleHistoryAnswer, handleHistoryCopyBatch, recordCopiedHistory } from './history-anchor.js'
import { isLocalNodeMember, markRepairingBeforeCopy } from './local-membership.js'
import { reportEngineError } from './report-error.js'
import { restoreSnapshotMigrations, schemaPageChecksum } from './sync-migrations.js'
import { reportSnapshotPosition, SyncRecovery } from './sync-recovery.js'
import { applySyncSchema, createSyncedTriggers } from './sync-schema.js'
import { advanceStreamDigest, copiedTables, copyMatchesManifests } from './sync-verification.js'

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

    try {
      await markRepairingBeforeCopy(engine)
      const savedState = await engine.log.getSyncState()
      const completedTables = savedState.phase === 'pending' ? [] : savedState.completedTables
      const requestId = randomUUID()
      engine.syncTableDigests.clear()
      await engine.log.setSyncMeta('syncing', undefined, sourcePeerId, requestId)
      await engine.config.transport.requestSync(
        sourcePeerId,
        engine.decorate({
          requestId,
          joinerNodeId: engine.nodeId,
          completedTables,
          supportsStreamVerification: true,
        }),
      )
      this.recovery.markRequestSent(requestId, sourcePeerId)
    } catch (err: unknown) {
      const wrappedErr = err instanceof Error ? err : new Error(String(err))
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
      throw wrappedErr
    }
  }

  async handleSyncBatchReceived(batch: SyncBatch, fromPeerId: string): Promise<void> {
    const engine = this.engine
    if (await handleHistoryCopyBatch(engine, batch.requestId)) return
    if (engine.syncState.phase !== 'syncing') return
    if (fromPeerId !== engine.syncState.sourcePeerId) return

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
        if (batch.schema) {
          const history = (engine.coordinatorState?.featureLevel ?? 0) >= 4 ? batch.rows : undefined
          if (schemaPageChecksum(batch.schema, history) !== batch.checksum)
            throw new SyncError('The schema snapshot checksum does not match')
          this.heldTriggers = await applySyncSchema(engine, batch.schema)
          if (history) await restoreSnapshotMigrations(engine.writerConn, history)
        }

        await this.sendSyncAck(fromPeerId, {
          requestId: batch.requestId,
          joinerNodeId: engine.nodeId,
          table: batch.table,
          batchIndex: batch.batchIndex,
          success: true,
        })
        return
      }

      if (!IDENTIFIER_RE.test(batch.table) || isReservedIdentifier(batch.table)) {
        throw new SyncError(`Invalid table name in sync batch: ${batch.table}`)
      }

      const expectedChecksum = createHash('sha256').update(canonicaliseForChecksum(batch.rows)).digest('hex')
      if (batch.checksum !== expectedChecksum) {
        throw new SyncError(`Checksum mismatch for ${batch.table} batch ${batch.batchIndex}`)
      }

      if (batch.batchIndex === 0 && !engine.syncState.completedTables.includes(batch.table)) {
        engine.syncTableDigests.delete(batch.table)
        await engine.tracker.stopCapturing(engine.writerConn, batch.table)
        await engine.writerConn.exec(`DELETE FROM "${batch.table}"`)
      }

      if (batch.rows.length > 0) {
        const columns = Object.keys(batch.rows[0])
        if (columns.length === 0) {
          throw new SyncError(`No columns in sync batch for ${batch.table}`)
        }
        for (const col of columns) {
          if (!IDENTIFIER_RE.test(col)) {
            throw new SyncError(`Invalid column name '${col}' in sync batch for ${batch.table}`)
          }
        }
        const columnSet = new Set(columns)
        for (const row of batch.rows) {
          const keys = Object.keys(row)
          if (keys.length !== columns.length || keys.some(k => !columnSet.has(k))) {
            throw new SyncError(`Row columns do not match batch columns for ${batch.table}`)
          }
        }
        const placeholders = columns.map(() => '?').join(', ')
        const colNames = columns.map(c => `"${c}"`).join(', ')
        const insertSql = `INSERT INTO "${batch.table}" (${colNames}) VALUES (${placeholders})`

        await engine.writerConn.transaction(async tx => {
          const stmt = await tx.prepare(insertSql)
          for (const row of batch.rows) {
            const values = columns.map(c => row[c])
            await stmt.run(...values)
          }
        })
      }

      engine.syncTableDigests.set(
        batch.table,
        advanceStreamDigest(engine.syncTableDigests.get(batch.table), batch.checksum, batch.rows.length),
      )

      if (batch.isLastBatchForTable) {
        await engine.log.setSyncTableStatus(batch.table, 'completed')
        engine.syncState.completedTables.push(batch.table)
        engine.expectedBatchIndex.delete(batch.table)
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
    this.recovery.noteCopyReceived(complete.requestId)

    try {
      for (const manifest of complete.manifests) {
        if (IDENTIFIER_RE.test(manifest.table)) {
          await engine.tracker.watch(engine.writerConn, manifest.table)
        }
      }

      await setForeignKeysEnabled(engine.writerConn, true)

      if (!(await copyMatchesManifests(engine, complete))) {
        await engine.log.wipeTables(engine.writerConn, copiedTables(engine, complete), engine.tracker)
        engine.syncState.phase = 'pending'
        engine.syncState.completedTables = []
        engine.expectedBatchIndex.clear()
        engine.syncTableDigests.clear()
        await engine.log.setSyncMeta('pending')
        await this.initiateSync()
        return
      }
      engine.syncTableDigests.clear()
      await createSyncedTriggers(engine.writerConn, this.heldTriggers)
      this.heldTriggers = []

      await recordCopiedHistory(engine, complete, fromPeerId)
      await engine.log.setLastAppliedSeq(fromPeerId, complete.snapshotSeq)

      const recordStmt = await prepareInsertAppliedChange(engine.writerConn)
      await recordStmt.run(fromPeerId, complete.snapshotSeq.toString(), Date.now() / 1000)

      const previousApplied = engine.appliedSeqByPeer.get(fromPeerId) ?? 0n
      if (complete.snapshotSeq > previousApplied) {
        engine.appliedSeqByPeer.set(fromPeerId, complete.snapshotSeq)
      }

      engine.syncState.phase = 'catching-up'
      engine.syncState.snapshotSeq = complete.snapshotSeq
      await engine.log.setSyncMeta('catching-up', complete.snapshotSeq)
      await reportSnapshotPosition(engine, fromPeerId, complete.snapshotSeq)

      engine.senderLoop.start()
      this.startCatchUpCheck()
    } catch {
      try {
        await setForeignKeysEnabled(engine.writerConn, true)
      } catch (pragmaErr: unknown) {
        const wrappedErr = pragmaErr instanceof Error ? pragmaErr : new Error(String(pragmaErr))
        engine.emitError({ error: wrappedErr, operation: 'sync-complete-pragma-restore', recoverable: false })
      }
      engine.emitError({
        error: new SyncError('Failed during sync completion handling'),
        operation: 'sync-complete-handling',
        recoverable: false,
      })
      return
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
