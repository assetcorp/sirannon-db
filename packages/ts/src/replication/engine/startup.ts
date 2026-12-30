import { loadPersistedHlc } from '../../core/sync/hlc-store.js'
import { selectMaxAppliedSourceSeqByNode, setForeignKeysEnabled } from '../../core/system-catalog/index.js'
import { ReplicationError, SyncError } from '../errors.js'
import { pageGroups } from '../pages/registry.js'
import { startCoordinatorMode, stopCoordinatorMode, stopCoordinatorTimers } from './coordinator-lifecycle.js'
import { prepareCoordinatorRejoinIfNeeded } from './coordinator-membership.js'
import { validateExistingRows } from './copy-snapshot.js'
import type { ReplicationEngine } from './engine.js'
import { ensureAnchoredToCurrentTerm } from './history-anchor.js'
import { refreshMemberAddresses } from './member-addresses.js'
import { claimStaticLog } from './missed-history.js'
import { keepsPageHistory } from './open-group.js'
import { applyRegistryMigrations, databaseWrites } from './replicated-migrations.js'
import { reportEngineError } from './report-error.js'
import { stopStandaloneUploads, uploadStandalone } from './standalone-storage.js'
import { loadTermHistory } from './term-history.js'
import { activeTransaction } from './transaction-context.js'
import { abortTransactionStream } from './transaction-stream.js'
import { wireTransportHandlers } from './transport-wiring.js'

async function loadAppliedSeqs(engine: ReplicationEngine): Promise<void> {
  for (const [nodeId, seq] of await selectMaxAppliedSourceSeqByNode(engine.writerConn)) {
    engine.appliedSeqByPeer.set(nodeId, seq)
  }
}

/**
 * Advances the engine's in-memory HLC past the highest timestamp that this
 * database stores, so that the clock stamps the next local write later than
 * every stored one. On a new database, which stores no timestamp, the function
 * changes nothing, and you can call it more than once because each call only
 * moves the clock forward.
 *
 * Code that promotes a node to primary should call it before the node's first
 * write as primary, so that every timestamp that the node issues is later than
 * the ones that it stamped in its previous role.
 */
export async function recoverHlcFromDurableState(engine: ReplicationEngine): Promise<void> {
  const persisted = await loadPersistedHlc(engine.writerConn)
  if (persisted !== null) {
    engine.hlc.receive(persisted)
  }
  const maxObserved = await engine.log.recoverMaxObservedHlc()
  if (maxObserved === null) return
  engine.hlc.receive(maxObserved)
}

/**
 * Advances the engine's in-memory HLC past the latest timestamp in a file from page replication, before the node's first
 * write as primary. For a database in an object store, the function starts from the clock in the file, because a read of
 * every version can fetch many pages.
 *
 * @param engine - The engine of the new primary.
 * @returns A promise that settles once the clock is past every timestamp in the file.
 * @internal
 */
export async function recoverHlcFromInstalledPages(engine: ReplicationEngine): Promise<void> {
  if (engine.database.groupStorage.member === null) return recoverHlcFromDurableState(engine)
  const latest = await engine.log.recoverInstalledHlc()
  if (latest !== null) engine.hlc.receive(latest)
}

function isLocalPrimary(engine: ReplicationEngine): boolean {
  return engine.isCoordinatorMode() ? engine.coordinatorAuthority : engine.config.topology.role === 'primary'
}

/**
 * Starts the first copy again on a replica whose saved sync status shows that the copy never finished, so that the
 * replica serves reads and joins the in-sync set only once a complete copy is in place. When the saved status shows a
 * copy that was still loading rows, the replica first empties its tables, because they hold part of that copy.
 *
 * A node starts nothing when it is the primary, when it trusts its file without a first copy, or when its saved
 * status shows a finished copy.
 *
 * @param engine - The node's engine.
 * @returns True when the node started a new first copy, and false when its file already holds a complete copy.
 * @throws {@link SyncError} when the replica must copy and its configuration has no change tracker.
 * @internal
 */
export async function restartUnfinishedFirstCopy(engine: ReplicationEngine): Promise<boolean> {
  if (!engine.initialSync || isLocalPrimary(engine) || (await engine.log.isSyncCompleted())) return false
  const savedState = await engine.log.getSyncState()
  if (savedState.phase === 'syncing') {
    if (!engine.tracker) {
      throw new SyncError('Initial sync requires a ChangeTracker in ReplicationConfig')
    }
    await engine.log.wipeTables(
      engine.writerConn,
      await engine.log.getTablesInFkOrder(engine.writerConn),
      engine.tracker,
    )
  }
  engine.syncState = {
    phase: 'pending',
    sourcePeerId: null,
    snapshotSeq: null,
    completedTables: [],
    totalTables: 0,
    startedAt: null,
    error: null,
  }
  await engine.log.setSyncMeta('pending')
  await engine.syncJoiner.initiateSync()
  return true
}

const databaseRegistrations = new WeakMap<ReplicationEngine, () => void>()

export async function startEngine(engine: ReplicationEngine): Promise<void> {
  await stopping.get(engine)
  if (engine.running) return
  const uploads = uploadStandalone(engine)
  if (uploads !== null && (!(await uploads) || engine.running)) return
  databaseRegistrations.set(engine, engine.database.registerReplicationEngine(databaseWrites(engine), !!engine.host))
  engine.running = true
  engine.history.active = false
  await engine.database.settleChangeLogPruning()
  try {
    await startEngineSteps(engine)
  } catch (error) {
    const { groupStorage } = engine.database
    if (await groupStorage.isSupersededAt(error)) groupStorage.discardOnClose()
    throw error
  }
  engine.history.active = true
  if (pageGroups.get(engine)?.changed()) return
  if (engine.host) ensureAnchoredToCurrentTerm(engine)
  await applyRegistryMigrations(engine)
}

async function startEngineSteps(engine: ReplicationEngine): Promise<void> {
  const installed = await keepsPageHistory(engine)
  if (!installed) {
    if (engine.host) await engine.writerConn.transaction(() => engine.log.ensureReplicationTables())
    else await engine.log.ensureReplicationTables()
    if (!engine.host) await validateExistingRows(engine)
    await recoverHlcFromDurableState(engine)
    await claimStaticLog(engine)
    await loadAppliedSeqs(engine)
  }
  engine.lastSentSeq = await engine.log.getPosition()
  engine.lastLocalSeq = engine.lastSentSeq
  await startCoordinatorMode(engine, installed)
  const pages = pageGroups.get(engine)
  if (!pages?.active()) {
    if (installed) throw new ReplicationError('The installed database requires a group with page replication')
    await loadTermHistory(engine)
    await prepareCoordinatorRejoinIfNeeded(engine)
  }

  wireTransportHandlers(engine)
  const transportConfig = {
    ...engine.config.transportConfig,
    localRole: engine.config.topology.role,
    groupId: engine.config.coordinator?.groupId ?? engine.config.transportConfig?.groupId,
    primaryTerm: engine.coordinatorState?.primaryTerm ?? engine.config.transportConfig?.primaryTerm,
    protocolVersion:
      engine.config.coordinator?.compatibility?.protocolVersion ?? engine.config.transportConfig?.protocolVersion,
    encrypted: engine.database.encryptedFile,
    maxChangeBytes: engine.config.maxChangeBytes,
  }
  await engine.config.transport.connect(engine.nodeId, transportConfig)
  await refreshMemberAddresses(engine).catch((err: unknown) =>
    reportEngineError(engine, err, 'coordinator-member-addresses', true),
  )

  if (pages?.changed()) return
  if (await restartUnfinishedFirstCopy(engine)) return
  const isPrimary = isLocalPrimary(engine)
  const syncCompleted = await engine.log.isSyncCompleted()

  if (engine.initialSync && !isPrimary && syncCompleted) {
    const savedState = await engine.log.getSyncState()
    if (savedState.phase === 'catching-up') {
      engine.syncState = {
        phase: 'catching-up',
        sourcePeerId: savedState.sourcePeerId,
        snapshotSeq: savedState.snapshotSeq,
        completedTables: [],
        totalTables: 0,
        startedAt: null,
        error: null,
      }
      engine.senderLoop.start()
      engine.syncJoiner.startCatchUpCheck()
      return
    }
    engine.syncState.phase = 'ready'
  }

  if (!engine.initialSync && engine.resumeFromSeq !== undefined) {
    engine.lastSentSeq = engine.resumeFromSeq
    await engine.log.setSyncMeta('ready', engine.resumeFromSeq)
    engine.syncState.phase = 'ready'
  } else if (!engine.initialSync && !syncCompleted) {
    const localSeq = await engine.log.getPosition()
    if (localSeq > 0n) {
      await engine.log.setSyncMeta('ready', localSeq)
    }
    engine.syncState.phase = 'ready'
  } else {
    engine.syncState.phase = 'ready'
  }

  engine.senderLoop.start()
}

const stopping = new WeakMap<ReplicationEngine, Promise<void>>()

export function stopEngine(engine: ReplicationEngine): Promise<void> {
  if (activeTransaction(engine))
    return Promise.reject(
      new ReplicationError('Stop the group after its write callback returns', 'WRITER_HELD_BY_CALLBACK'),
    )
  const pending = stopping.get(engine)
  if (pending) return pending
  if (!engine.running) return stopStandaloneUploads(engine)
  const done = stopRegisteredEngine(engine).finally(() => stopping.delete(engine))
  stopping.set(engine, done)
  return done
}

async function stopRegisteredEngine(engine: ReplicationEngine): Promise<void> {
  if (!engine.running) return
  engine.running = false
  engine.history.cancelResumes()
  engine.peerTracker.recheckWaiters()
  try {
    await stopEngineSteps(engine)
  } finally {
    databaseRegistrations.get(engine)?.()
    databaseRegistrations.delete(engine)
  }
}

async function stopEngineSteps(engine: ReplicationEngine): Promise<void> {
  pageGroups.get(engine)?.stop()
  await abortTransactionStream(engine)
  stopCoordinatorTimers(engine)

  engine.syncJoiner.stopTimers()
  engine.syncServer.abortAll()

  if (engine.syncState.phase === 'syncing') {
    try {
      await setForeignKeysEnabled(engine.writerConn, true)
    } catch (err: unknown) {
      const wrappedErr = err instanceof Error ? err : new Error(String(err))
      engine.emitError({ error: wrappedErr, operation: 'engine-stop-pragma-restore', recoverable: false })
    }
  }

  await engine.senderLoop.stop()
  await stopCoordinatorMode(engine)
  await engine.config.transport.disconnect()
  await engine.database.settleChangeLogPruning()
}
