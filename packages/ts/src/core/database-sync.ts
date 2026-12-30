import type { ChangeLogRetention } from './cdc/change-log-retention.js'
import { DEVICE_SYNC_PUSHED_SEQ_META_KEY, selectDurablePushCursor } from './cdc/device-retention.js'
import type { UnreadableChangeError } from './cdc/logged-row.js'
import type { DatabaseCdcController } from './database-cdc.js'
import type { DeviceSyncPort, DeviceSyncPullState } from './device-sync-port.js'
import type { SQLiteConnection } from './driver/types.js'
import { CHANGES_TABLE } from './internal-tables.js'
import { mirrorSchemaVersion } from './migrations/schema-version.js'
import type { PageMaintenance } from './replication-engines.js'
import { BatchApplier } from './sync/batch-applier.js'
import { BatchReader } from './sync/batch-reader.js'
import { LWWResolver } from './sync/conflict/lww.js'
import { catchUpLocalColumnVersions } from './sync/local-column-versions.js'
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
  selectMetaValue,
  upsertMetaValue,
} from './system-catalog/index.js'
import type { ChangeEvent } from './types.js'

type RunExclusive = <T>(op: () => Promise<T>) => Promise<T>

const PULL_SEQ_META_KEY = 'device_sync_pull_seq'
const PULL_EPOCH_META_KEY = 'device_sync_pull_epoch'
const RESYNC_REQUIRED_META_KEY = 'device_sync_resync_required'

export type { DeviceSyncPort, DeviceSyncPullState } from './device-sync-port.js'

export class DatabaseSyncController {
  private pkResolver: PkResolver | null = null
  private cachedOn: SQLiteConnection | null = null
  private tablesReady = false
  private metaReady = false
  private outboxReader: BatchReader | null = null
  private unpushedAfterSeq: bigint | null = null
  private snapshotGate = false
  private readonly defaultResolver = new LWWResolver()

  constructor(
    private readonly runExclusive: RunExclusive,
    private readonly acquireWriter: () => SQLiteConnection,
    private readonly cdc: DatabaseCdcController,
    private readonly retention: ChangeLogRetention,
  ) {
    retention.hold(() => this.unpushedAfterSeq)
  }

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
        beforeApply: tx => catchUpLocalColumnVersions(tx, source.nodeId),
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
      identity: () => this.runExclusive(async () => ({ nodeId: (await this.cdc.stamps.ensure()).nodeId })),
      applyPulledTransaction: (changes, pullSeq, resolver) => this.applyPulledTransaction(changes, pullSeq, resolver),
      stagePulledChanges: events => this.stagePulled(events),
      applyStagedPull: (resolver, onChange) => this.applyStagedPull(resolver, onChange),
      recoverStagedPull: (resolver, onChange) => this.recoverStagedPullState(resolver, onChange),
      readOutboxBatch: (afterSeq, limit, onUnreadable) => this.readOutboxBatch(afterSeq, limit, onUnreadable),
      countOutboxPending: afterSeq => this.countOutboxPending(afterSeq),
      getPushCursor: () => this.getPushCursor(),
      setPushCursor: seq => this.setPushCursor(seq),
      getPullState: () => this.getPullState(),
      getResyncRequired: () => this.getResyncRequired(),
      setResyncRequired: required => this.setResyncRequired(required),
      setPullState: (seq, epoch) => this.setPullState(seq, epoch),
      protectUnpushedChanges: pushedSeq => this.protectUnpushedChanges(pushedSeq),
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

  private async readOutboxBatch(
    afterSeq: bigint,
    limit: number,
    onUnreadable?: (seq: bigint, error: Error) => void,
  ): Promise<ReplicationBatch | null> {
    const unreadable: UnreadableChangeError[] = []
    const batch = await this.runExclusive(async () => {
      const reader = await this.ensureOutboxReader()
      return reader.readBatch(afterSeq, limit, undefined, true, undefined, error => unreadable.push(error))
    })
    for (const error of unreadable) onUnreadable?.(error.seq, error)
    return batch
  }

  private countOutboxPending(afterSeq: bigint): Promise<number> {
    return this.runExclusive(async () => {
      const writer = this.acquireWriter()
      await this.ensureSyncTables(writer)
      const stamper = await this.cdc.stamps.ensure()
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

  private getPushCursor(): Promise<bigint> {
    return this.runExclusive(async () => {
      const writer = await this.ensureMeta()
      const pushed = await selectDurablePushCursor(writer)
      if (pushed !== null) return pushed
      await upsertMetaValue(writer, DEVICE_SYNC_PUSHED_SEQ_META_KEY, '0')
      return 0n
    })
  }

  private setPushCursor(seq: bigint): Promise<void> {
    return this.runExclusive(async () => {
      const writer = await this.ensureMeta()
      await upsertMetaValue(writer, DEVICE_SYNC_PUSHED_SEQ_META_KEY, seq.toString())
    })
  }

  private protectUnpushedChanges(pushedSeq: bigint): void {
    this.unpushedAfterSeq = pushedSeq
    this.retention.noteProgress()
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
    const stamper = await this.cdc.stamps.ensure()
    const pkResolver = this.resolverOn(writer)
    this.outboxReader ??= new BatchReader(writer, stamper.nodeId, CHANGES_TABLE, pkResolver, true)
    return this.outboxReader
  }

  private async ensureApplier(): Promise<BatchApplier> {
    const writer = this.acquireWriter()
    await this.ensureSyncTables(writer)
    const stamper = await this.cdc.stamps.ensure()

    return new BatchApplier(writer, stamper.nodeId, stamper.hlc, fromNodeId => this.lastAppliedSeq(fromNodeId), {
      tracker: this.cdc.changeTracker ?? undefined,
      changesTable: CHANGES_TABLE,
      beforeApply: tx => catchUpLocalColumnVersions(tx, stamper.nodeId),
    })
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
