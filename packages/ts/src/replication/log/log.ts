import type { ChangeTracker } from '../../core/cdc/change-tracker.js'
import type { SQLiteConnection } from '../../core/driver/types.js'
import { CHANGES_TABLE } from '../../core/internal-tables.js'
import { type ApplyStagedGroupOptions, BatchApplier } from '../../core/sync/batch-applier.js'
import type { BatchApplierOptions } from '../../core/sync/batch-applier-options.js'
import { BatchReader } from '../../core/sync/batch-reader.js'
import { BATCH_TARGET_BYTES, DEFAULT_MAX_CHANGE_BYTES } from '../../core/sync/change-bytes.js'
import { DumpOps } from '../../core/sync/dump.js'
import type { HLC } from '../../core/sync/hlc.js'
import { checkLoggedChange } from '../../core/sync/logged-change.js'
import { PkResolver } from '../../core/sync/pk.js'
import { StampOps } from '../../core/sync/stamp-ops.js'
import type { ApplyResult, ConflictResolver, ReplicationBatch, SyncPhase, SyncTableManifest } from '../types.js'
import { SchemaOps } from './schema.js'
import { StateOps } from './state.js'

/**
 * Gives the replication engine one object for every read and write that it
 * makes against the change log and the sync state that this node stores in
 * SQLite.
 *
 * Each method passes the call to one helper: BatchReader for outbound batches,
 * BatchApplier for inbound batches and conflict resolution, StampOps for
 * stamping local changes, DumpOps for table dumps and manifests, SchemaOps for
 * the replication tables, the schema dump, and table wipes, StateOps for
 * sequence and sync metadata, and PkResolver for cached primary-key lookups.
 *
 * @internal
 */
export class ReplicationLog {
  private readonly pkResolver: PkResolver
  private readonly state: StateOps
  private readonly schema: SchemaOps
  private readonly batchReader: BatchReader
  private readonly batchApplier: BatchApplier
  private readonly stampOps: StampOps
  private readonly dump: DumpOps

  private readonly changesTable: string

  constructor(
    conn: SQLiteConnection,
    private readonly localNodeId: string,
    hlc: HLC,
    options: Omit<BatchApplierOptions, 'beforeApply'> = {},
    private readonly maxChangeBytes = DEFAULT_MAX_CHANGE_BYTES,
  ) {
    const changesTable = options.changesTable ?? CHANGES_TABLE
    this.changesTable = changesTable
    this.pkResolver = new PkResolver(conn)
    this.state = new StateOps(conn)
    this.schema = new SchemaOps(conn, changesTable)
    this.batchReader = new BatchReader(conn, localNodeId, changesTable, this.pkResolver)
    this.batchApplier = new BatchApplier(
      conn,
      localNodeId,
      hlc,
      fromNodeId => this.state.getLastAppliedSeq(fromNodeId),
      { ...options, changesTable },
    )
    const noteWide = (seq: bigint) => this.noteWideChange(seq)
    this.stampOps = new StampOps(localNodeId, hlc, changesTable, row =>
      checkLoggedChange(row, this.pkResolver, this.maxChangeBytes, noteWide),
    )
    this.dump = new DumpOps(conn, this.pkResolver)
  }

  async ensureReplicationTables(): Promise<void> {
    await this.schema.ensureReplicationTables()
    await this.batchReader.recoverReadBounds()
  }
  recoverReadBounds(): Promise<void> {
    return this.batchReader.recoverReadBounds()
  }

  noteWideChange(seq: bigint): void {
    this.batchReader.noteWideChange(seq)
  }

  readBatch(
    afterSeq: bigint,
    batchSize: number,
    origins?: readonly string[],
    describeTransactions = false,
  ): Promise<ReplicationBatch | null> {
    return this.batchReader.readBatch(
      afterSeq,
      batchSize,
      origins,
      describeTransactions,
      Math.min(BATCH_TARGET_BYTES, this.maxChangeBytes),
    )
  }

  stampChanges(tx: SQLiteConnection, afterSeq: bigint, txId: string, hlc?: string): Promise<void> {
    return this.stampOps.stampChanges(tx, afterSeq, txId, hlc)
  }

  updateColumnVersions(tx: SQLiteConnection, afterSeq: bigint, through?: bigint): Promise<void> {
    return this.stampOps.updateColumnVersions(tx, afterSeq, through)
  }

  applyBatch(
    batch: ReplicationBatch,
    resolver: ConflictResolver | ((table: string) => ConflictResolver),
    recordProgress?: (tx: SQLiteConnection) => Promise<void>,
  ): Promise<ApplyResult> {
    return this.batchApplier.applyBatch(batch, resolver, recordProgress)
  }

  applyStream(options: ApplyStagedGroupOptions) {
    return this.batchApplier.applyStagedGroup(options)
  }

  getLastAppliedSeq(fromNodeId: string): Promise<bigint> {
    return this.state.getLastAppliedSeq(fromNodeId)
  }

  setLastAppliedSeq(fromNodeId: string, seq: bigint): Promise<void> {
    return this.state.setLastAppliedSeq(fromNodeId, seq)
  }

  getPeerAckedSeq(peerNodeId: string): Promise<bigint> {
    return this.state.getPeerAckedSeq(peerNodeId)
  }

  getLocalSeq(): Promise<bigint> {
    return this.state.getLocalSeq(this.changesTable)
  }

  getLocalWriteSeq(): Promise<bigint> {
    return this.state.getNodeChangeSeq(this.changesTable, this.localNodeId)
  }

  recoverMaxObservedHlc(): Promise<string | null> {
    return this.state.recoverMaxObservedHlc(this.changesTable)
  }

  recoverInstalledHlc(): Promise<string | null> {
    return this.state.recoverInstalledHlc(this.changesTable)
  }

  getPosition(): Promise<bigint> {
    return this.state.getPosition(this.changesTable)
  }

  getLowestActiveSyncSeq(): bigint | null {
    return this.state.getLowestActiveSyncSeq()
  }

  registerActiveSyncSeq(seq: bigint): void {
    this.state.registerActiveSyncSeq(seq)
  }

  unregisterActiveSyncSeq(seq: bigint): void {
    this.state.unregisterActiveSyncSeq(seq)
  }

  dumpTableOnConnection(
    conn: SQLiteConnection,
    table: string,
    batchSize: number,
  ): AsyncGenerator<{ rows: Record<string, unknown>[]; checksum: string; isLast: boolean }> {
    return this.dump.dumpTableOnConnection(conn, table, batchSize)
  }

  dumpSchema(conn: SQLiteConnection, excludePrefix?: string): Promise<string[]> {
    return this.schema.dumpSchema(conn, excludePrefix)
  }

  dumpViewsAndTriggers(conn: SQLiteConnection): Promise<string[]> {
    return this.schema.dumpViewsAndTriggers(conn)
  }

  getTablesInFkOrder(conn: SQLiteConnection): Promise<string[]> {
    return this.schema.getTablesInFkOrder(conn)
  }

  wipeTables(conn: SQLiteConnection, tables: string[], tracker: ChangeTracker): Promise<void> {
    return this.schema.wipeTables(conn, tables, tracker)
  }

  setSyncTableStatus(table: string, status: string, rowCount?: number, pkHash?: string): Promise<void> {
    return this.state.setSyncTableStatus(table, status, rowCount, pkHash)
  }

  setSyncMeta(phase: SyncPhase, snapshotSeq?: bigint, sourcePeerId?: string, requestId?: string): Promise<void> {
    return this.state.setSyncMeta(phase, snapshotSeq, sourcePeerId, requestId)
  }

  getSyncState(): Promise<{
    phase: SyncPhase
    completedTables: string[]
    snapshotSeq: bigint | null
    sourcePeerId: string | null
  }> {
    return this.state.getSyncState()
  }

  isSyncCompleted(): Promise<boolean> {
    return this.state.isSyncCompleted()
  }

  generateManifest(conn: SQLiteConnection, table: string): Promise<SyncTableManifest> {
    return this.dump.generateManifest(conn, table)
  }

  verifyManifest(manifest: SyncTableManifest): Promise<boolean> {
    return this.dump.verifyManifest(manifest)
  }
}
