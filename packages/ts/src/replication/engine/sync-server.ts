import { createHash } from 'node:crypto'
import { maxChangeBytes } from '../../core/sync/change-bytes.js'
import { SyncError } from '../errors.js'
import { snapshotPageRows } from '../log/snapshot-bytes.js'
import { canonicaliseForChecksum } from '../log.js'
import type { SyncAck, SyncBatch, SyncRequest, SyncTableManifest } from '../types.js'
import { IDENTIFIER_RE } from './constants.js'
import { openCopySnapshot } from './copy-snapshot.js'
import { encryptionRequired, refusePlaintextPeer, withholdsDataFrom } from './encryption-refusal.js'
import type { ReplicationEngine } from './engine.js'
import type { ActiveSyncSession } from './internal-types.js'
import { groupReplaysSchemaObjects } from './schema-statement.js'
import { snapshotOpener } from './standalone-storage.js'
import { SyncBatchAcks } from './sync-batch-acks.js'
import { sendExpiryRules } from './sync-expiry-rules.js'
import { copyPageChecksum, sendMigrationHistory } from './sync-migrations.js'
import { advanceStreamDigest } from './sync-verification.js'
import { answerSyncFromHistory, ensurePrimaryTermStart } from './term-history.js'

/**
 * Answers a joining node's first-sync request by streaming the schema, then each table's rows in batches, and last a
 * manifest for every table that it streamed.
 *
 * @internal
 */
export class SyncServer {
  private readonly activeSyncs = new Map<string, ActiveSyncSession>()
  private readonly acks: SyncBatchAcks
  private readonly opening = new Map<string, { peer: string }>()

  constructor(private readonly engine: ReplicationEngine) {
    this.acks = new SyncBatchAcks(engine)
  }

  private async rejectSyncRequest(fromPeerId: string, request: SyncRequest, error: string): Promise<void> {
    await this.engine.config.transport.sendSyncAck(
      fromPeerId,
      this.engine.decorate({
        requestId: request.requestId,
        joinerNodeId: request.joinerNodeId,
        table: '__schema__',
        batchIndex: -1,
        success: false,
        error,
      }),
    )
  }

  async handleSyncRequest(request: SyncRequest, fromPeerId: string): Promise<void> {
    const engine = this.engine
    const knownPeers = engine.config.transport.peers()
    if (!knownPeers.has(fromPeerId) || request.joinerNodeId !== fromPeerId) return

    if (withholdsDataFrom(engine, knownPeers.get(fromPeerId))) {
      const refusal = encryptionRequired(fromPeerId)
      await this.rejectSyncRequest(fromPeerId, request, `${refusal.code}: ${refusal.message}`).finally(() =>
        refusePlaintextPeer(engine, fromPeerId),
      )
      return
    }

    if (engine.isCoordinatorMode()) {
      try {
        await engine.verifyPrimaryAuthority()
        await ensurePrimaryTermStart(engine)
      } catch (err: unknown) {
        const wrappedErr = err instanceof Error ? err : new Error(String(err))
        await this.rejectSyncRequest(fromPeerId, request, wrappedErr.message)
        return
      }
      if (await answerSyncFromHistory(engine, request, fromPeerId)) return
    } else if (!engine.config.topology.canWrite()) {
      await this.rejectSyncRequest(fromPeerId, request, 'This node cannot serve syncs')
      return
    }

    if (this.activeSyncs.has(request.requestId) || this.opening.has(request.requestId)) {
      await this.rejectSyncRequest(fromPeerId, request, 'Duplicate requestId')
      return
    }

    if (this.activeSyncs.size + this.opening.size >= engine.maxConcurrentSyncs) {
      await this.rejectSyncRequest(fromPeerId, request, 'Sync capacity reached, retry later')
      return
    }

    const openConnection = snapshotOpener(engine)
    if (!openConnection) {
      await this.rejectSyncRequest(fromPeerId, request, 'No snapshot connection factory configured')
      return
    }

    for (const table of request.completedTables) {
      if (!IDENTIFIER_RE.test(table)) {
        await this.rejectSyncRequest(fromPeerId, request, `Invalid table name in completedTables: ${table}`)
        return
      }
    }

    const reservation = { peer: fromPeerId }
    this.opening.set(request.requestId, reservation)
    let snapshot: Awaited<ReturnType<typeof openCopySnapshot>>
    engine.log.registerActiveSyncSeq(0n)
    try {
      snapshot = await openCopySnapshot(engine, openConnection)
      engine.log.registerActiveSyncSeq(snapshot.snapshotSeq)
    } catch (err) {
      if (this.opening.get(request.requestId) !== reservation) return
      this.opening.delete(request.requestId)
      await this.rejectSyncRequest(
        fromPeerId,
        request,
        `Failed to open snapshot connection: ${err instanceof Error ? err.message : String(err)}`,
      )
      return
    } finally {
      engine.log.unregisterActiveSyncSeq(0n)
    }

    const { snapshotSeq, readConn, historyPoint, allTables } = snapshot
    if (this.opening.get(request.requestId) !== reservation) {
      engine.log.unregisterActiveSyncSeq(snapshotSeq)
      await readConn.close()
      return
    }
    this.opening.delete(request.requestId)
    const completedSet = new Set((engine.coordinatorState?.featureLevel ?? 0) >= 4 ? [] : request.completedTables)
    const tables = allTables.filter(t => !completedSet.has(t))

    const timeoutTimer = setTimeout(
      () => this.abortSyncSession(request.requestId),
      engine.maxSyncDurationMs,
    ) as ReturnType<typeof setTimeout> & { unref?: () => void }
    timeoutTimer.unref?.()

    const session: ActiveSyncSession = {
      requestId: request.requestId,
      joinerNodeId: request.joinerNodeId,
      readConn,
      snapshotSeq,
      tables,
      totalTables: allTables.length,
      completedTables: new Set(request.completedTables),
      startedAt: Date.now(),
      timeoutTimer,
      aborted: false,
      streamVerification: request.supportsStreamVerification === true,
      tableDigests: new Map(),
      historyPoint,
    }

    this.activeSyncs.set(request.requestId, session)

    this.serveSyncSession(session).catch((err: unknown) => {
      const wrappedErr = err instanceof Error ? err : new Error(String(err))
      engine.emitError({ error: wrappedErr, operation: 'sync-session-serve', peerId: fromPeerId, recoverable: true })
      this.abortSyncSession(request.requestId)
    })
  }

  handleSyncAckReceived(ack: SyncAck): void {
    this.acks.received(ack)
  }

  private abortSyncSession(requestId: string): void {
    const session = this.activeSyncs.get(requestId)
    if (!session) return

    session.aborted = true

    this.acks.abort(requestId)

    try {
      session.readConn.close().catch((err: unknown) => {
        const wrappedErr = err instanceof Error ? err : new Error(String(err))
        this.engine.emitError({
          error: wrappedErr,
          operation: 'sync-session-abort-close',
          peerId: session.joinerNodeId,
          recoverable: true,
        })
      })
    } catch (err: unknown) {
      const wrappedErr = err instanceof Error ? err : new Error(String(err))
      this.engine.emitError({
        error: wrappedErr,
        operation: 'sync-session-abort-close',
        peerId: session.joinerNodeId,
        recoverable: true,
      })
    }
    this.engine.log.unregisterActiveSyncSeq(session.snapshotSeq)
    this.activeSyncs.delete(requestId)
    clearTimeout(session.timeoutTimer)
  }

  abortAll(): void {
    this.opening.clear()
    for (const [requestId] of this.activeSyncs) {
      this.abortSyncSession(requestId)
    }
  }

  abortSessionsForPeer(peerId: string): void {
    for (const [id, reservation] of this.opening) if (reservation.peer === peerId) this.opening.delete(id)
    for (const [requestId, session] of this.activeSyncs) {
      if (session.joinerNodeId === peerId) {
        this.abortSyncSession(requestId)
      }
    }
  }

  private refreshSessionDeadline(session: ActiveSyncSession): void {
    clearTimeout(session.timeoutTimer)
    const timer = setTimeout(
      () => this.abortSyncSession(session.requestId),
      this.engine.maxSyncDurationMs,
    ) as ReturnType<typeof setTimeout> & { unref?: () => void }
    timer.unref?.()
    session.timeoutTimer = timer
  }

  private async serveSyncSession(session: ActiveSyncSession): Promise<void> {
    const engine = this.engine
    const schemaDdl = await engine.log.dumpSchema(session.readConn)
    if (groupReplaysSchemaObjects(engine)) schemaDdl.push(...(await engine.log.dumpViewsAndTriggers(session.readConn)))
    const manifests: SyncTableManifest[] = []
    const schemaChecksum = copyPageChecksum(schemaDdl)

    const schemaAck = await this.acks.send(session.joinerNodeId, {
      requestId: session.requestId,
      table: '__schema__',
      batchIndex: 0,
      rows: [],
      schema: schemaDdl,
      checksum: schemaChecksum,
      isLastBatchForTable: true,
      totalTables: session.totalTables,
    })
    if (!schemaAck.success) {
      this.abortSyncSession(session.requestId)
      return
    }
    this.refreshSessionDeadline(session)
    const sendPage = async (page: SyncBatch): Promise<boolean> => {
      const ack = await this.acks.send(session.joinerNodeId, page)
      if (!ack.success) {
        this.abortSyncSession(session.requestId)
        return false
      }
      this.refreshSessionDeadline(session)
      return true
    }
    const migrationManifest = await sendMigrationHistory(engine, session, sendPage)
    if (migrationManifest) manifests.push(migrationManifest)
    const expiryManifest =
      migrationManifest || !engine.isCoordinatorMode() ? await sendExpiryRules(engine, session, sendPage) : undefined
    if (expiryManifest) manifests.push(expiryManifest)

    for (const table of session.tables) {
      if (session.aborted) return

      let batchIndex = 0
      for await (const { rows, checksum, isLast } of engine.log.dumpTableOnConnection(
        session.readConn,
        table,
        await snapshotPageRows(
          session.readConn,
          table,
          maxChangeBytes(engine.config.maxChangeBytes),
          engine.syncBatchSize,
        ),
      )) {
        if (session.aborted) return

        const ack = await this.acks.send(session.joinerNodeId, {
          requestId: session.requestId,
          table,
          batchIndex,
          rows,
          checksum,
          isLastBatchForTable: isLast,
        })
        if (!ack.success) {
          this.abortSyncSession(session.requestId)
          return
        }
        this.refreshSessionDeadline(session)
        session.tableDigests.set(table, advanceStreamDigest(session.tableDigests.get(table), checksum, rows.length))

        batchIndex += 1
      }

      if (batchIndex === 0) {
        const emptyChecksum = createHash('sha256').update(canonicaliseForChecksum([])).digest('hex')
        const emptyAck = await this.acks.send(session.joinerNodeId, {
          requestId: session.requestId,
          table,
          batchIndex: 0,
          rows: [],
          checksum: emptyChecksum,
          isLastBatchForTable: true,
        })
        if (!emptyAck.success) {
          this.abortSyncSession(session.requestId)
          return
        }
        this.refreshSessionDeadline(session)
        session.tableDigests.set(table, advanceStreamDigest(undefined, emptyChecksum, 0))
      }

      session.completedTables.add(table)
    }

    if (session.aborted) return

    for (const table of session.tables) {
      if (session.streamVerification) {
        const streamDigest = session.tableDigests.get(table)
        if (!streamDigest) {
          throw new SyncError(`Missing stream digest for table ${table}`, session.requestId)
        }
        manifests.push({ table, rowCount: streamDigest.rowCount, batchDigest: streamDigest.digest })
      } else {
        manifests.push(await engine.log.generateManifest(session.readConn, table))
      }
    }

    await engine.config.transport.sendSyncComplete(
      session.joinerNodeId,
      engine.decorate({
        requestId: session.requestId,
        snapshotSeq: session.snapshotSeq,
        manifests,
        historyPoint: session.historyPoint,
      }),
    )

    try {
      await session.readConn.exec('COMMIT')
    } catch (err: unknown) {
      const wrappedErr = err instanceof Error ? err : new Error(String(err))
      engine.emitError({
        error: wrappedErr,
        operation: 'sync-session-commit',
        peerId: session.joinerNodeId,
        recoverable: true,
      })
    }
    try {
      await session.readConn.close()
    } catch (err: unknown) {
      const wrappedErr = err instanceof Error ? err : new Error(String(err))
      engine.emitError({
        error: wrappedErr,
        operation: 'sync-session-close',
        peerId: session.joinerNodeId,
        recoverable: true,
      })
    }
    engine.senderLoop.missedHistory.copied(session.joinerNodeId, session.snapshotSeq)
    engine.log.unregisterActiveSyncSeq(session.snapshotSeq)
    clearTimeout(session.timeoutTimer)
    this.activeSyncs.delete(session.requestId)
  }
}
