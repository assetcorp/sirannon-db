import type { SQLiteConnection } from '../driver/types.js'
import { isReservedIdentifier } from '../internal-tables.js'
import type { ApplyTally } from './batch-applier-options.js'
import { ensureColumnVersions } from './column-versions/open.js'
import type { ColumnVersions } from './column-versions/types.js'
import { resolveConflict } from './conflict/resolve-conflict.js'
import { BatchValidationError } from './errors.js'
import { HLC } from './hlc.js'
import { declaredKey, deletedRowIds, previousRowId, type RowKey, sameKey, storedRowId } from './row-identity.js'
import { RowWriter } from './row-writer.js'
import type { ConflictResolver, ReplicationChange } from './types.js'
import { IDENTIFIER_RE } from './validators.js'

type Resolver = ConflictResolver | ((table: string) => ConflictResolver)
type Row = Record<string, unknown>

export class RowChangeApplier {
  constructor(
    private readonly changesTable: string,
    private readonly localNodeId: string,
  ) {}

  async apply(tx: SQLiteConnection, change: ReplicationChange, resolver: Resolver, tally: ApplyTally): Promise<void> {
    if (!IDENTIFIER_RE.test(change.table) || isReservedIdentifier(change.table))
      throw new BatchValidationError(`Invalid table name: ${change.table}`)
    tally.versions ??= await ensureColumnVersions(tx)
    await this.applyRow(tx, change, resolver, tally, tally.versions)
    await tally.versions.flush()
  }

  private async applyRow(
    tx: SQLiteConnection,
    change: ReplicationChange,
    resolver: Resolver,
    tally: ApplyTally,
    versions: ColumnVersions,
  ): Promise<void> {
    tally.keys ??= new Map()
    const key = await declaredKey(tx, change.table, tally.keys)
    const rows = new RowWriter(key, this.changesTable, versions)
    const existing = await rows.findExistingRow(tx, change)
    const { oldData, newData } = change
    if (change.operation === 'update' && oldData && newData && !sameKey(key.columns, oldData, newData)) {
      const oldId = await previousRowId(tx, key, change.table, oldData, newData, change.rowId)
      const accepted = await this.move(tx, rows, key, change, existing, oldId, resolver, tally)
      if (!accepted) tally.skipped++
      return
    }

    if (change.operation === 'delete') return this.remove(tx, rows, key, change, existing, resolver, tally)

    let accepted: ReplicationChange | null = change
    if (!existing) {
      if (newData && (await acceptsAbsent(rows, change, change.rowId, change.operation === 'insert'))) {
        await rows.insertRow(tx, change)
        await rows.recordColumnVersions(change, newData)
      } else accepted = null
    } else if (await written(tally, change.table, change.rowId)) {
      await rows.applyAfterSameTransaction(tx, change, existing)
    } else {
      accepted = await this.resolveRow(tx, rows, change, existing, change.rowId, resolver, tally)
      if (accepted) await writeResolved(tx, rows, change, existing, accepted)
    }
    if (!accepted) tally.skipped++
    else {
      tally.writtenRows.add(`${change.table}\u0000${change.rowId}`)
      tally.applied++
    }
  }

  private async remove(
    tx: SQLiteConnection,
    rows: RowWriter,
    key: RowKey,
    received: ReplicationChange,
    existing: Row | undefined,
    resolver: Resolver,
    tally: ApplyTally,
  ): Promise<void> {
    const { sent, stored } = await deletedRowIds(tx, key, received, existing)
    const change = { ...received, rowId: stored }
    let deleted = true
    if (!existing) await rows.recordTombstone(change)
    else if (await written(tally, change.table, stored)) await rows.applyAfterSameTransaction(tx, change, existing)
    else {
      const accepted = await this.resolveRow(tx, rows, change, existing, stored, resolver, tally)
      if (!accepted) {
        tally.skipped++
        return
      }
      await writeResolved(tx, rows, change, existing, accepted)
      deleted = accepted.operation === 'delete'
    }
    if (deleted && sent !== stored) await rows.recordTombstone({ ...change, rowId: sent })
    for (const rowId of [stored, sent]) tally.writtenRows.add(`${change.table}\u0000${rowId}`)
    tally.applied++
  }

  private async move(
    tx: SQLiteConnection,
    rows: RowWriter,
    key: RowKey,
    change: ReplicationChange,
    source: Row | undefined,
    oldId: string,
    resolver: Resolver,
    tally: ApplyTally,
  ): Promise<boolean> {
    const { columns } = key
    const before = change.oldData
    const after = change.newData
    if (!before || !after) return false
    let accepted = change
    if (!source) {
      if (!(await acceptsAbsent(rows, change, oldId, false))) return false
    } else if (!(await written(tally, change.table, oldId))) {
      const decision = await this.resolveRow(tx, rows, change, source, oldId, resolver, tally)
      if (!decision) return false
      accepted = decision
    } else {
      const merged = { ...source }
      for (const [col, value] of Object.entries(after)) if (!sameKey([col], before, after)) merged[col] = value
      accepted = { ...change, newData: merged }
    }

    let data = accepted.newData ?? after
    const mergedKey = (image: Row) => {
      if (sameKey(columns, image, before)) return 'old'
      if (sameKey(columns, image, after)) return 'new'
      throw new BatchValidationError('A resolved key move must retain the old or the new primary key')
    }
    let identity = mergedKey(data)
    const target = { ...change, oldData: after }
    const found = await rows.findExistingRow(tx, target)
    const occupied = found && source && sameKey(columns, found, source) ? undefined : found
    const occupiedId = occupied ? ((await storedRowId(tx, key, change.table, occupied)) ?? change.rowId) : change.rowId
    if ((!occupied || occupiedId !== change.rowId) && !(await acceptsAbsent(rows, change, change.rowId, true)))
      return false
    if (occupied && !(await written(tally, change.table, occupiedId))) {
      const decision = await this.resolveRow(tx, rows, accepted, occupied, occupiedId, resolver, tally)
      if (!decision) return false
      const destinationData = decision.newData ?? data
      const destinationKey = mergedKey(destinationData)
      if (identity === 'new') {
        data = destinationData
        identity = destinationKey
      }
    }
    if (identity === 'new' && occupied) {
      await rows.deleteRow(tx, target)
      if (occupiedId !== change.rowId) {
        await rows.retireKey(change, occupiedId)
        tally.writtenRows.add(`${change.table}\u0000${occupiedId}`)
      }
    }

    const effective = { ...change, rowId: identity === 'old' ? oldId : change.rowId, newData: data }
    if (source) await rows.applyRemoteChange(tx, effective)
    else await rows.insertRow(tx, effective)
    if (effective.rowId !== oldId) await rows.retireKey(change, oldId)
    await rows.recordColumnVersions(effective, data)
    tally.writtenRows.add(`${change.table}\u0000${oldId}`)
    tally.writtenRows.add(`${change.table}\u0000${effective.rowId}`)
    tally.applied++
    return true
  }

  private async resolveRow(
    tx: SQLiteConnection,
    rows: RowWriter,
    change: ReplicationChange,
    existing: Row,
    rowId: string,
    resolver: Resolver,
    tally: ApplyTally,
  ): Promise<ReplicationChange | null> {
    tally.conflicts++
    const localHlc = await rows.getLocalHlcForRow(tx, change.table, rowId)
    const resolution = await resolveConflict(resolver, {
      table: change.table,
      rowId,
      localHlc,
      remoteHlc: change.hlc,
      remoteChange: change,
      localChange: {
        table: change.table,
        operation: 'update',
        rowId,
        primaryKey: Object.fromEntries(
          Object.keys(change.primaryKey)
            .filter(col => Object.hasOwn(existing, col))
            .map(col => [col, existing[col]]),
        ),
        hlc: localHlc ?? '',
        txId: '',
        nodeId: this.localNodeId,
        newData: existing,
        oldData: null,
      },
    })
    if (resolution.action === 'accept_remote') return change
    if (resolution.action !== 'merge' || !resolution.mergedData) return null
    return {
      ...change,
      operation: 'update',
      oldData: change.oldData ?? change.newData,
      newData: { ...existing, ...resolution.mergedData },
    }
  }
}

async function writeResolved(
  tx: SQLiteConnection,
  rows: RowWriter,
  change: ReplicationChange,
  stored: Row,
  accepted: ReplicationChange,
): Promise<void> {
  await rows.applyRemoteChange(tx, accepted)
  if (accepted === change || !accepted.newData) await rows.recordColumnVersions(accepted, accepted.newData)
  else await rows.recordMergedColumnVersions(change, stored, accepted.newData)
}

async function acceptsAbsent(
  rows: RowWriter,
  change: ReplicationChange,
  id: string,
  insert: boolean,
): Promise<boolean> {
  const deletedAt = await rows.getAbsentRowHlc(change.table, id)
  return deletedAt === null ? insert : HLC.compare(change.hlc, deletedAt) >= 0
}

async function written(tally: ApplyTally, table: string, rowId: string): Promise<boolean> {
  const key = `${table}\u0000${rowId}`
  return tally.writtenRows.has(key) || !!(await tally.priorRows?.has(key))
}
