import type { SQLiteConnection } from '../driver/types.js'
import { CHANGES_TABLE, isReservedIdentifier } from '../internal-tables.js'
import { trustedStatement } from '../prepared-statements.js'
import { insertDdlChange, selectMaxChangeSeq, updateChangeStampsAfterSeqSql } from '../system-catalog/index.js'
import { openStreamedRows } from '../system-catalog/streamed-rows-table.js'
import { applyMetadataChange, assertMetadataChangeAllowed, isMetadataChange } from './applied-expiry-rule.js'
import { ApplyScope } from './apply-scope.js'
import type {
  ApplyGroupOptions,
  ApplyStagedGroupOptions,
  ApplyTally,
  BatchApplierOptions,
  StagedGroupResult,
} from './batch-applier-options.js'
import { assertTablesExist, type PlannedGroup, planBatch } from './batch-plan.js'
import { attributeChangeSeqs } from './change-seqs.js'
import { computeChecksum } from './checksum.js'
import { BatchValidationError } from './errors.js'
import type { HLC } from './hlc.js'
import { persistHlcClock } from './hlc-store.js'
import { REMOTE_ORIGIN_NODE_ID } from './origins.js'
import { completeStagedPush, recordAppliedSeqs, StagedPushSource, stagePushedChanges } from './push-staging.js'
import { RowChangeApplier } from './row-change-applier.js'
import {
  receivedSchemaChange,
  runSchemaChange,
  type SchemaChangeEffects,
  undoSchemaChangeEffects,
} from './schema-change-run.js'
import type { ApplyResult, ConflictResolver, ReplicationBatch, ReplicationChange } from './types.js'
import { IDENTIFIER_RE } from './validators.js'

export type {
  ApplyGroupOptions,
  ApplyStagedGroupOptions,
  StagedGroupEntry,
  StagedGroupResult,
  StagedGroupSource,
} from './batch-applier-options.js'

export class BatchApplier {
  private readonly rows: RowChangeApplier
  private readonly changesTable: string
  private readonly scope: ApplyScope

  constructor(
    private readonly conn: SQLiteConnection,
    localNodeId: string,
    private readonly hlc: HLC,
    private readonly getLastAppliedSeq: (fromNodeId: string) => Promise<bigint>,
    private readonly options: BatchApplierOptions = {},
  ) {
    this.changesTable = options.changesTable ?? CHANGES_TABLE
    this.rows = new RowChangeApplier(this.changesTable, localNodeId)
    this.scope = new ApplyScope(this.changesTable, options.triggerGuards ?? 'local')
  }

  async applyBatch(
    batch: ReplicationBatch,
    resolver: ConflictResolver | ((table: string) => ConflictResolver),
    recordProgress?: (tx: SQLiteConnection) => Promise<void>,
  ): Promise<ApplyResult> {
    const expectedChecksum = computeChecksum(batch.changes)
    if (batch.checksum !== expectedChecksum) {
      throw new BatchValidationError(`Checksum mismatch: expected ${expectedChecksum}, got ${batch.checksum}`)
    }

    for (const change of batch.changes) {
      assertMetadataChangeAllowed(change, this.options)
      if (!isMetadataChange(change.operation)) {
        if (!IDENTIFIER_RE.test(change.table) || isReservedIdentifier(change.table)) {
          throw new BatchValidationError(`Invalid table name: ${change.table}`)
        }
      }
    }

    const seqs = attributeChangeSeqs(batch)
    await assertTablesExist(this.conn, batch.changes)

    const lastApplied = await this.getLastAppliedSeq(batch.sourceNodeId)
    const fromDevice = this.options.triggerGuards !== 'received'
    if (!fromDevice && (batch.afterSeq ?? 0n) > lastApplied)
      throw new BatchValidationError('The replica does not hold the preceding batch')
    if (batch.toSeq <= lastApplied) {
      return { applied: 0, skipped: batch.changes.length, conflicts: 0, droppedTables: [] }
    }

    const plan = await planBatch(this.conn, batch, seqs, lastApplied, fromDevice)
    if (recordProgress && !plan.skipped && plan.groups.length === 1 && plan.groups[0].kind === 'apply') {
      const finish = async (tx: SQLiteConnection) => {
        await this.mergeHlc(batch.hlcRange.max, tx)
        await recordProgress(tx)
      }
      return this.applyGroup(this.groupOptions(batch.sourceNodeId, plan.groups[0], resolver, finish))
    }
    const total: ApplyResult = { applied: 0, skipped: plan.skipped, conflicts: 0, droppedTables: [] }
    if (
      this.options.groupReplicationWrites &&
      plan.groups.length > 1 &&
      plan.groups.every(group => group.kind === 'apply') &&
      batch.changes.every(change => !isMetadataChange(change.operation))
    ) {
      const grouped = await this.applyRowsTogether(batch.sourceNodeId, plan.groups, resolver)
      if (grouped) {
        await this.mergeHlc(batch.hlcRange.max)
        return { ...grouped, skipped: grouped.skipped + plan.skipped, droppedTables: [] }
      }
    }
    for (const group of plan.groups) {
      const result = await this.applyPlannedGroup(batch.sourceNodeId, group, resolver)
      total.applied += result.applied
      total.skipped += result.skipped
      total.conflicts += result.conflicts
      total.droppedTables.push(...result.droppedTables)
    }

    await this.mergeHlc(batch.hlcRange.max)

    return total
  }

  private async applyRowsTogether(source: string, groups: PlannedGroup[], resolver: ApplyGroupOptions['resolver']) {
    let retrySeparately = false
    try {
      return await this.scope.run(
        this.conn,
        async tx => {
          const total = { applied: 0, skipped: 0, conflicts: 0 }
          try {
            for (const group of groups) {
              const result = await this.applyWithin(tx, this.groupOptions(source, group, resolver), {
                undo: [],
                droppedTables: [],
              })
              total.applied += result.applied
              total.skipped += result.skipped
              total.conflicts += result.conflicts
            }
          } catch (error) {
            retrySeparately = true
            throw error
          }
          return total
        },
        async tx => {
          const keys = await tx.prepare(
            "SELECT 1 FROM main.sqlite_schema WHERE type = 'table' AND instr(upper(sql), 'REFERENCES') > 0 LIMIT 1",
          )
          return !(await keys.get())
        },
      )
    } catch (error) {
      if (!retrySeparately) throw error
      return null
    }
  }

  private groupOptions(
    sourceNodeId: string,
    group: PlannedGroup,
    resolver: ApplyGroupOptions['resolver'],
    finish?: ApplyGroupOptions['withinTx'],
  ): ApplyGroupOptions {
    return {
      sourceNodeId,
      txId: group.txId,
      resolver,
      changes: group.entries.map(entry => entry.change),
      withinTx: async tx => {
        await recordAppliedSeqs(
          tx,
          sourceNodeId,
          group.entries.flatMap(entry => entry.seqs),
        )
        if (finish) await finish(tx)
      },
    }
  }

  private async applyPlannedGroup(
    sourceNodeId: string,
    group: PlannedGroup,
    resolver: ConflictResolver | ((table: string) => ConflictResolver),
  ): Promise<ApplyResult> {
    if (group.kind === 'stage') {
      await stagePushedChanges(this.conn, sourceNodeId, group.entries)
      return { applied: 0, skipped: 0, conflicts: 0, droppedTables: [] }
    }
    if (group.kind === 'complete') {
      const seqs = group.entries.flatMap(entry => entry.seqs)
      return this.applyStagedGroup({
        source: new StagedPushSource(this.conn, sourceNodeId, group.entries),
        resolver,
        withinTx: tx => completeStagedPush(tx, sourceNodeId, seqs),
      })
    }
    return this.applyGroup(this.groupOptions(sourceNodeId, group, resolver))
  }

  async applyGroup(options: ApplyGroupOptions): Promise<ApplyResult> {
    const effects: SchemaChangeEffects = { undo: [], droppedTables: [] }

    try {
      const result = await this.scope.run(this.conn, tx => this.applyWithin(tx, options, effects))
      return { ...result, droppedTables: effects.droppedTables }
    } catch (err) {
      undoSchemaChangeEffects(effects)
      throw err
    }
  }

  private async applyWithin(tx: SQLiteConnection, options: ApplyGroupOptions, effects: SchemaChangeEffects) {
    const { sourceNodeId, txId, changes, resolver, withinTx } = options
    const seqBefore = await this.selectMaxChangeSeq(tx)
    if (this.options.beforeApply) await this.options.beforeApply(tx)
    const tally: ApplyTally = { applied: 0, skipped: 0, conflicts: 0, writtenRows: new Set() }
    for (const change of changes) {
      await this.applyChange(tx, sourceNodeId, change, effects, tally, resolver)
    }

    await this.stampAppliedEcho(tx, seqBefore, sourceNodeId, txId, changes)

    if (withinTx) await withinTx(tx)

    return { applied: tally.applied, skipped: tally.skipped, conflicts: tally.conflicts }
  }

  private async applyChange(
    tx: SQLiteConnection,
    source: string,
    change: ReplicationChange,
    effects: SchemaChangeEffects,
    tally: ApplyTally,
    resolver: ApplyGroupOptions['resolver'],
  ): Promise<void> {
    if (change.operation === 'ddl') return this.applySchemaChange(tx, source, change, effects, tally)
    if (change.operation === 'migration' || change.operation === 'expiry') {
      await applyMetadataChange(tx, this.changesTable, change, source, this.options)
      tally.applied++
      return
    }
    if (!['insert', 'update', 'delete'].includes(change.operation))
      throw new BatchValidationError('Unknown change operation')
    return this.rows.apply(tx, change, resolver, tally)
  }

  private async applySchemaChange(
    tx: SQLiteConnection,
    sourceNodeId: string,
    ddl: ReplicationChange,
    effects: SchemaChangeEffects,
    tally: ApplyTally,
  ): Promise<void> {
    if (!ddl.ddlStatement) throw new BatchValidationError('Unsafe or missing DDL statement: none')
    const planned = receivedSchemaChange(ddl.ddlStatement)
    await runSchemaChange(tx, planned, this.options.tracker ?? null, effects, statement => tx.exec(statement), {
      watchCreated: this.options.watchCreated?.(),
    })
    if (this.options.appliedSchemaChanges === 'logged') {
      await insertDdlChange(tx, this.changesTable, {
        ddlStatement: ddl.ddlStatement,
        nodeId: sourceNodeId,
        txId: ddl.txId,
        hlc: ddl.hlc,
      })
    }
    tally.keys?.clear()
    tally.versions = undefined
    tally.applied += 1
  }

  /**
   * Applies one staged transaction, reading its changes from `source` one batch
   * at a time so that memory use stays bounded for a transaction of any size.
   * The method writes every batch, the echo stamps, and the `withinTx` work
   * inside one local transaction, so a failure at any step rolls all of it back.
   */
  async applyStagedGroup(options: ApplyStagedGroupOptions): Promise<StagedGroupResult> {
    const { source, resolver, withinTx, replicationSource } = options
    const effects: SchemaChangeEffects = { undo: [], droppedTables: [] }
    try {
      return await this.scope.run(this.conn, async tx => {
        const seqBefore = await this.selectMaxChangeSeq(tx)
        if (this.options.beforeApply) {
          await this.options.beforeApply(tx)
        }

        const tally: ApplyTally = { applied: 0, skipped: 0, conflicts: 0, writtenRows: new Set() }
        if (replicationSource) tally.priorRows = await openStreamedRows(tx)
        let cursor = 0n
        let lastSeq: bigint | null = null
        let txId = ''
        let sawFirst = false
        let sourceNodeId = REMOTE_ORIGIN_NODE_ID
        let maxHlc = ''

        while (true) {
          const batch = await source.nextBatch(cursor)
          if (batch.length === 0) break
          for (const entry of batch) {
            const change = entry.change
            if (!replicationSource && isMetadataChange(change.operation)) {
              throw new BatchValidationError('A staged device transaction cannot carry a DDL change')
            }
            if (
              !isMetadataChange(change.operation) &&
              (!IDENTIFIER_RE.test(change.table) || isReservedIdentifier(change.table))
            ) {
              throw new BatchValidationError(`Invalid table name: ${change.table}`)
            }
            if (!sawFirst) {
              txId = change.txId
              sawFirst = true
            } else if (change.txId !== txId) {
              throw new BatchValidationError(
                `Staged rows span more than one transaction: '${txId}' and '${change.txId}'`,
              )
            }
            if (sourceNodeId === REMOTE_ORIGIN_NODE_ID && change.nodeId !== '') {
              sourceNodeId = change.nodeId
            }
            if (change.hlc > maxHlc) {
              maxHlc = change.hlc
            }
            await this.applyChange(tx, replicationSource ?? sourceNodeId, change, effects, tally, resolver)
            cursor = entry.seq
            lastSeq = entry.seq
          }
          if (replicationSource && tally.priorRows) {
            await recordAppliedSeqs(
              tx,
              replicationSource,
              batch.map(entry => entry.seq),
            )
            await tally.priorRows.add(tally.writtenRows)
            tally.writtenRows.clear()
          }
        }
        await tally.priorRows?.clear()

        await this.stampAppliedEchoStamps(tx, seqBefore, sourceNodeId, txId, maxHlc)

        if (withinTx) {
          await withinTx(tx)
        }

        const { applied, skipped, conflicts } = tally
        return { applied, skipped, conflicts, droppedTables: effects.droppedTables, maxHlc, lastSeq }
      })
    } catch (error) {
      undoSchemaChangeEffects(effects)
      throw error
    }
  }

  async mergeHlc(remoteHlc: string, conn: SQLiteConnection = this.conn): Promise<void> {
    try {
      const merged = this.hlc.receive(remoteHlc)
      await persistHlcClock(conn, merged)
    } catch {
      return
    }
  }

  private async selectMaxChangeSeq(tx: SQLiteConnection): Promise<string> {
    return (await selectMaxChangeSeq(tx, this.changesTable)).toString()
  }

  private async stampAppliedEcho(
    tx: SQLiteConnection,
    seqBefore: string,
    sourceNodeId: string,
    txId: string,
    txChanges: readonly ReplicationChange[],
  ): Promise<void> {
    let maxHlc = ''
    for (const change of txChanges) {
      if (change.hlc > maxHlc) {
        maxHlc = change.hlc
      }
    }
    await this.stampAppliedEchoStamps(tx, seqBefore, sourceNodeId, txId, maxHlc)
  }

  private async stampAppliedEchoStamps(
    tx: SQLiteConnection,
    seqBefore: string,
    sourceNodeId: string,
    txId: string,
    maxHlc: string,
  ): Promise<void> {
    const stmt = await trustedStatement(tx, updateChangeStampsAfterSeqSql(this.changesTable))
    await stmt.run(sourceNodeId, txId, maxHlc, seqBefore)
  }
}
