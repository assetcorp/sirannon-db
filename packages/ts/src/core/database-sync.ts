import { DEVICE_SYNC_PUSHED_SEQ_META_KEY } from './cdc/device-retention.js'
import type { DatabaseCdcController } from './database-cdc.js'
import type { DeviceSyncPort, DeviceSyncPullState } from './device-sync-port.js'
import type { SQLiteConnection } from './driver/types.js'
import { CHANGES_TABLE } from './internal-tables.js'
import { mirrorSchemaVersion } from './migrations/schema-version.js'
import type { PageMaintenance } from './replication-engines.js'
import { BatchApplier } from './sync/batch-applier.js'
import { BatchReader } from './sync/batch-reader.js'
import { LWWResolver } from './sync/conflict/lww.js'
import { REMOTE_ORIGIN_NODE_ID } from './sync/origins.js'
import { PkResolver } from './sync/pk.js'
import {
  abortSnapshotLoad,
  applySnapshotSchema,
  beginSnapshotLoad,
  endSnapshotLoad,
  loadSnapshotPage,
  snapshotLoadPending,
} from './sync/snapshot-apply.js'
import {
  applyStagedTransactions,
  recoverStagedPull,
  type StagedRecovery,
  stagePulledChanges,
} from './sync/staged-pull.js'
import { recordLocalColumnVersions } from './sync/stamp-ops.js'
import type { ApplyResult, ConflictResolver, ReplicationBatch, ReplicationChange } from './sync/types.js'
import { SEQ_STRING_RE } from './sync/validators.js'
import {
  type AppliedMigrationRow,
  ensureBatchApplyTables,
  ensureChangesTable,
  ensureMetaTable,
  ensureStagedPushChangesTable,
  highestMigrationVersion,
  replaceMigrationHistory,
  selectCountOutboundChanges,
  selectMaxAppliedSourceSeq,
  selectMaxChangeSeq,
  selectMetaValue,
  upsertMetaValue,
} from './system-catalog/index.js'
import type { ChangeEvent } from './types.js'

type RunExclusive = <T>(op: () => Promise<T>) => Promise<T>

const PULL_SEQ_META_KEY = 'device_sync_pull_seq'
const PULL_EPOCH_META_KEY = 'device_sync_pull_epoch'
const RESYNC_REQUIRED_META_KEY = 'device_sync_resync_required'
const COLUMN_VERSIONS_SEQ_META_KEY = 'device_sync_column_versions_seq'

export type { DeviceSyncPort, DeviceSyncPullState } from './device-sync-port.js'

export class DatabaseSyncController {
  private pkResolver: PkResolver | null = null
  private cachedOn: SQLiteConnection | null = null
  private tablesReady = false
  private metaReady = false
  private outboxReader: BatchReader | null = null
  private localPruneBoundary: bigint | null = null
  private snapshotGate = false
  private readonly defaultResolver = new LWWResolver()

  constructor(
    private readonly runExclusive: RunExclusive,
    private readonly acquireWriter: () => SQLiteConnection,
    private readonly cdc: DatabaseCdcController,
  ) {}

  applyChanges(
    batch: ReplicationBatch,
    resolver?: ConflictResolver | ((table: string) => ConflictResolver),
    maintenance?: PageMaintenance,
  ): Promise<ApplyResult> {
    if (maintenance) return this.applyThroughMaintenance(batch, maintenance, resolver)
    return this.runExclusive(async () => {
      const applier = await this.ensureApplier()
      const result = await applier.applyBatch(batch, resolver ?? this.defaultResolver)
      if (result.droppedTables.length > 0) {
        await this.cdc.changeTracker?.pruneDroppedTables(this.acquireWriter(), result.droppedTables)
      }
      return result
    })
  }

  private async applyThroughMaintenance(
    batch: ReplicationBatch,
    maintenance: PageMaintenance,
    resolver?: ConflictResolver | ((table: string) => ConflictResolver),
  ): Promise<ApplyResult> {
    const tablesCommitted = this.tablesReady
    const result = await maintenance(async (writer, source) => {
      if (!tablesCommitted) await createSyncTables(writer)
      const tracker = this.cdc.changeTracker ?? undefined
      const applier = new BatchApplier(writer, source.nodeId, source.hlc, id => selectMaxAppliedSourceSeq(writer, id), {
        tracker,
        beforeApply: tx => this.catchUpLocalColumnVersions(tx, source.nodeId),
      })
      const result = await applier.applyBatch(batch, resolver ?? this.defaultResolver)
      if (result.droppedTables.length) await tracker?.pruneDroppedTables(writer, result.droppedTables)
      return result
    })
    this.tablesReady = true
    return result
  }

  devicePort(): DeviceSyncPort {
    return {
      identity: () => this.runExclusive(async () => ({ nodeId: (await this.cdc.ensureStamper()).nodeId })),
      applyPulledTransaction: (changes, pullSeq, resolver) => this.applyPulledTransaction(changes, pullSeq, resolver),
      stagePulledChanges: events => this.stagePulled(events),
      applyStagedPull: (resolver, onChange) => this.applyStagedPull(resolver, onChange),
      recoverStagedPull: (resolver, onChange) => this.recoverStagedPullState(resolver, onChange),
      readOutboxBatch: (afterSeq, limit) => this.readOutboxBatch(afterSeq, limit),
      countOutboxPending: afterSeq => this.countOutboxPending(afterSeq),
      getPushCursor: () => this.getMetaSeq(DEVICE_SYNC_PUSHED_SEQ_META_KEY).then(seq => seq ?? 0n),
      setPushCursor: seq => this.setMetaSeq(DEVICE_SYNC_PUSHED_SEQ_META_KEY, seq),
      getPullState: () => this.getPullState(),
      getResyncRequired: () => this.getResyncRequired(),
      setResyncRequired: required => this.setResyncRequired(required),
      setPullState: (seq, epoch) => this.setPullState(seq, epoch),
      protectUnpushedChanges: pushedSeq => {
        this.localPruneBoundary = pushedSeq
        this.applyLocalPruneBoundary()
      },
      snapshotLoadPending: () => this.runExclusive(() => snapshotLoadPending(this.acquireWriter())),
      beginSnapshotLoad: tables => this.beginSnapshotLoad(tables),
      applySnapshotSchema: schema => this.runExclusive(() => applySnapshotSchema(this.acquireWriter(), schema)),
      loadSnapshotPage: (table, rows) => this.runExclusive(() => loadSnapshotPage(this.acquireWriter(), table, rows)),
      replaceMigrationHistory: rows => this.replaceMigrationHistory(rows),
      endSnapshotLoad: tables => this.endSnapshotLoad(tables),
      abortSnapshotLoad: () => this.runExclusive(() => abortSnapshotLoad(this.acquireWriter())),
    }
  }

  get snapshotLoadBlocked(): boolean {
    return this.snapshotGate
  }

  seedSnapshotGate(): void {
    this.snapshotGate = true
  }

  private applyPulledTransaction(
    changes: readonly ReplicationChange[],
    pullSeq: bigint,
    resolver?: ConflictResolver | ((table: string) => ConflictResolver),
  ): Promise<ApplyResult> {
    return this.runExclusive(async () => {
      if (changes.length === 0) {
        return { applied: 0, skipped: 0, conflicts: 0, droppedTables: [] }
      }

      await this.ensureMeta()
      const applier = await this.ensureApplier()

      let maxHlc = ''
      let sourceNodeId = REMOTE_ORIGIN_NODE_ID
      for (const change of changes) {
        if (change.hlc > maxHlc) maxHlc = change.hlc
        if (sourceNodeId === REMOTE_ORIGIN_NODE_ID && change.nodeId !== '') sourceNodeId = change.nodeId
      }

      const result = await applier.applyGroup({
        sourceNodeId,
        txId: changes[0].txId,
        changes,
        resolver: resolver ?? this.defaultResolver,
        withinTx: tx => upsertMetaValue(tx, PULL_SEQ_META_KEY, pullSeq.toString()),
      })

      if (result.droppedTables.length > 0) {
        await this.cdc.changeTracker?.pruneDroppedTables(this.acquireWriter(), result.droppedTables)
      }
      if (maxHlc !== '') {
        await applier.mergeHlc(maxHlc)
      }
      return result
    })
  }

  private stagePulled(events: readonly ChangeEvent[]): Promise<bigint | null> {
    return this.runExclusive(async () => {
      await this.ensureMeta()
      return stagePulledChanges(this.acquireWriter(), events)
    })
  }

  private applyStagedPull(
    resolver?: ConflictResolver | ((table: string) => ConflictResolver),
    onChange?: (event: ChangeEvent) => void,
  ): Promise<bigint | null> {
    return this.runExclusive(async () => {
      await this.ensureMeta()
      const applier = await this.ensureApplier()
      return applyStagedTransactions(this.acquireWriter(), applier, this.stagedApplyOptions(resolver, onChange))
    })
  }

  private recoverStagedPullState(
    resolver?: ConflictResolver | ((table: string) => ConflictResolver),
    onChange?: (event: ChangeEvent) => void,
  ): Promise<StagedRecovery> {
    return this.runExclusive(async () => {
      const writer = await this.ensureMeta()
      const applier = await this.ensureApplier()
      const recorded = await selectMetaValue(writer, PULL_SEQ_META_KEY)
      const appliedFloor = recorded !== null && SEQ_STRING_RE.test(recorded) ? BigInt(recorded) : null
      return recoverStagedPull(writer, applier, appliedFloor, this.stagedApplyOptions(resolver, onChange))
    })
  }

  private stagedApplyOptions(
    resolver?: ConflictResolver | ((table: string) => ConflictResolver),
    onChange?: (event: ChangeEvent) => void,
  ): {
    resolver: ConflictResolver | ((table: string) => ConflictResolver)
    withinTx: (tx: SQLiteConnection, appliedThroughSeq: bigint) => Promise<void>
    onChange?: (event: ChangeEvent) => void
  } {
    return {
      resolver: resolver ?? this.defaultResolver,
      withinTx: (tx, appliedThroughSeq) => upsertMetaValue(tx, PULL_SEQ_META_KEY, appliedThroughSeq.toString()),
      onChange,
    }
  }

  private replaceMigrationHistory(rows: readonly AppliedMigrationRow[]): Promise<void> {
    return this.runExclusive(async () => {
      const writer = this.acquireWriter()
      await replaceMigrationHistory(writer, rows)
      await mirrorSchemaVersion(writer, highestMigrationVersion(rows))
    })
  }

  private async beginSnapshotLoad(tables: readonly string[]): Promise<void> {
    this.snapshotGate = true
    try {
      await this.runExclusive(() => beginSnapshotLoad(this.acquireWriter(), tables, this.cdc.changeTracker))
    } catch (err) {
      this.snapshotGate = await this.runExclusive(() => snapshotLoadPending(this.acquireWriter()))
      throw err
    }
  }

  private async endSnapshotLoad(tables: readonly string[]): Promise<void> {
    await this.runExclusive(() => endSnapshotLoad(this.acquireWriter(), tables, this.cdc.changeTracker))
    this.snapshotGate = false
  }

  private applyLocalPruneBoundary(): void {
    if (this.localPruneBoundary !== null) {
      this.cdc.changeTracker?.setPruneBoundary('device-sync', this.localPruneBoundary)
    }
  }

  private readOutboxBatch(afterSeq: bigint, limit: number): Promise<ReplicationBatch | null> {
    return this.runExclusive(async () => {
      this.applyLocalPruneBoundary()
      const reader = await this.ensureOutboxReader()
      return reader.readBatch(afterSeq, limit)
    })
  }

  private countOutboxPending(afterSeq: bigint): Promise<number> {
    return this.runExclusive(async () => {
      this.applyLocalPruneBoundary()
      const writer = this.acquireWriter()
      await this.ensureSyncTables(writer)
      const stamper = await this.cdc.ensureStamper()
      return selectCountOutboundChanges(writer, CHANGES_TABLE, afterSeq, stamper.nodeId)
    })
  }

  private getResyncRequired(): Promise<boolean> {
    return this.runExclusive(async () => {
      const writer = await this.ensureMeta()
      return (await selectMetaValue(writer, RESYNC_REQUIRED_META_KEY)) === '1'
    })
  }

  private setResyncRequired(required: boolean): Promise<void> {
    return this.runExclusive(async () => {
      const writer = await this.ensureMeta()
      await upsertMetaValue(writer, RESYNC_REQUIRED_META_KEY, required ? '1' : '0')
    })
  }

  private getPullState(): Promise<DeviceSyncPullState | null> {
    return this.runExclusive(async () => {
      const writer = await this.ensureMeta()
      const seq = await selectMetaValue(writer, PULL_SEQ_META_KEY)
      if (seq === null || !SEQ_STRING_RE.test(seq)) return null
      const epoch = await selectMetaValue(writer, PULL_EPOCH_META_KEY)
      return { seq: BigInt(seq), epoch: epoch ?? undefined }
    })
  }

  private setPullState(seq: bigint, epoch?: string): Promise<void> {
    return this.runExclusive(async () => {
      const writer = await this.ensureMeta()
      await upsertMetaValue(writer, PULL_SEQ_META_KEY, seq.toString())
      if (epoch !== undefined) {
        await upsertMetaValue(writer, PULL_EPOCH_META_KEY, epoch)
      }
    })
  }

  private getMetaSeq(key: string): Promise<bigint | null> {
    return this.runExclusive(async () => {
      const writer = await this.ensureMeta()
      const value = await selectMetaValue(writer, key)
      if (value === null || !SEQ_STRING_RE.test(value)) return null
      return BigInt(value)
    })
  }

  private setMetaSeq(key: string, seq: bigint): Promise<void> {
    return this.runExclusive(async () => {
      const writer = await this.ensureMeta()
      await upsertMetaValue(writer, key, seq.toString())
    })
  }

  private async ensureMeta(): Promise<SQLiteConnection> {
    const writer = this.acquireWriter()
    if (!this.metaReady) {
      await ensureMetaTable(writer)
      this.metaReady = true
    }
    return writer
  }

  private async ensureSyncTables(writer: SQLiteConnection): Promise<void> {
    if (!this.tablesReady) {
      await createSyncTables(writer)
      this.tablesReady = true
    }
  }

  private resolverOn(writer: SQLiteConnection): PkResolver {
    if (this.pkResolver === null || this.cachedOn !== writer) {
      this.pkResolver = new PkResolver(writer)
      this.outboxReader = null
      this.cachedOn = writer
    }
    return this.pkResolver
  }

  private async ensureOutboxReader(): Promise<BatchReader> {
    const writer = this.acquireWriter()
    await this.ensureSyncTables(writer)
    const stamper = await this.cdc.ensureStamper()
    const pkResolver = this.resolverOn(writer)
    this.outboxReader ??= new BatchReader(writer, stamper.nodeId, CHANGES_TABLE, pkResolver, true, true)
    return this.outboxReader
  }

  private async ensureApplier(): Promise<BatchApplier> {
    const writer = this.acquireWriter()
    await this.ensureSyncTables(writer)
    const stamper = await this.cdc.ensureStamper()

    return new BatchApplier(writer, stamper.nodeId, stamper.hlc, fromNodeId => this.lastAppliedSeq(fromNodeId), {
      tracker: this.cdc.changeTracker ?? undefined,
      changesTable: CHANGES_TABLE,
      beforeApply: tx => this.catchUpLocalColumnVersions(tx, stamper.nodeId),
    })
  }

  private async catchUpLocalColumnVersions(tx: SQLiteConnection, localNodeId: string): Promise<void> {
    const recorded = await selectMetaValue(tx, COLUMN_VERSIONS_SEQ_META_KEY)
    const afterSeq = recorded !== null && SEQ_STRING_RE.test(recorded) ? BigInt(recorded) : 0n
    const latestSeq = await selectMaxChangeSeq(tx, CHANGES_TABLE)
    if (latestSeq <= afterSeq) return
    await recordLocalColumnVersions(tx, CHANGES_TABLE, localNodeId, afterSeq)
    await upsertMetaValue(tx, COLUMN_VERSIONS_SEQ_META_KEY, latestSeq.toString())
  }

  private lastAppliedSeq(fromNodeId: string): Promise<bigint> {
    return selectMaxAppliedSourceSeq(this.acquireWriter(), fromNodeId)
  }
}

async function createSyncTables(writer: SQLiteConnection): Promise<void> {
  await ensureChangesTable(writer, CHANGES_TABLE)
  await ensureBatchApplyTables(writer)
  await ensureStagedPushChangesTable(writer)
}
