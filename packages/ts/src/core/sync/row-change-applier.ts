import type { SQLiteConnection } from '../driver/types.js'
import { isReservedIdentifier } from '../internal-tables.js'
import type { ApplyTally } from './batch-applier-options.js'
import { resolveConflict } from './conflict/resolve-conflict.js'
import { BatchValidationError } from './errors.js'
import { HLC } from './hlc.js'
import { declaredKey, previousRowId } from './row-identity.js'
import { RowWriter } from './row-writer.js'
import type { ConflictResolver, ReplicationChange } from './types.js'

export class RowChangeApplier {
  constructor(
    private readonly changesTable: string,
    private readonly localNodeId: string,
  ) {}
  async apply(
    tx: SQLiteConnection,
    change: ReplicationChange,
    resolver: ConflictResolver | ((table: string) => ConflictResolver),
    tally: ApplyTally,
  ): Promise<void> {
    if (isReservedIdentifier(change.table)) {
      throw new BatchValidationError(`Invalid table name: ${change.table}`)
    }

    const rowKey = `${change.table}\u0000${change.rowId}`
    tally.keys ??= new Map()
    const key = await declaredKey(tx, change.table, tally.keys)
    const rows = new RowWriter(key, this.changesTable)
    const oldId = await previousRowId(tx, key, change.oldData, change.newData, change.rowId)
    const oldKey = `${change.table}\u0000${oldId}`
    const existingRow = await rows.findExistingRow(tx, change)

    if (existingRow === undefined) {
      if (await this.applyToAbsentRow(tx, rows, change, tally)) tally.writtenRows.add(rowKey)
      return
    }

    if (tally.writtenRows.has(oldKey) || (tally.priorRows && (await tally.priorRows.has(oldKey)))) {
      await rows.applyAfterSameTransaction(tx, change, existingRow)
      if (oldId !== change.rowId) {
        await rows.retireKey(tx, change, oldId)
        await rows.recordColumnVersions(tx, change, change.newData)
      }
      tally.writtenRows.add(rowKey)
      tally.applied += 1
      return
    }

    tally.conflicts += 1
    const localHlc = await rows.getLocalHlcForRow(tx, change.table, oldId)

    const localChange: ReplicationChange = {
      table: change.table,
      operation: 'update',
      rowId: oldId,
      primaryKey: change.primaryKey,
      hlc: localHlc ?? '',
      txId: '',
      nodeId: this.localNodeId,
      newData: existingRow,
      oldData: null,
    }

    let acceptedId = change.rowId
    const resolution = await resolveConflict(resolver, {
      table: change.table,
      rowId: oldId,
      localChange,
      remoteChange: change,
      localHlc,
      remoteHlc: change.hlc,
    })

    if (resolution.action === 'accept_remote') {
      await rows.applyRemoteChange(tx, change)
      await rows.recordColumnVersions(tx, change, change.newData)
    } else if (resolution.action === 'merge' && resolution.mergedData) {
      acceptedId = await previousRowId(
        tx,
        key,
        { ...existingRow, ...resolution.mergedData },
        change.newData,
        change.rowId,
      )
      await rows.applyMergedData(tx, change, resolution.mergedData)
      await rows.recordColumnVersions(tx, { ...change, rowId: acceptedId }, resolution.mergedData)
    } else {
      tally.skipped += 1
      return
    }
    if (oldId !== acceptedId) {
      await rows.retireKey(tx, change, oldId)
      tally.writtenRows.add(oldKey)
    }
    tally.applied += 1
    tally.writtenRows.add(`${change.table}\u0000${acceptedId}`)
  }

  private async applyToAbsentRow(
    tx: SQLiteConnection,
    rows: RowWriter,
    change: ReplicationChange,
    tally: ApplyTally,
  ): Promise<boolean> {
    if (change.operation === 'delete') {
      await rows.recordTombstone(tx, change)
      tally.applied += 1
      return true
    }
    const deletedAt = await rows.getAbsentRowHlc(tx, change.table, change.rowId)
    const wins = deletedAt === null ? change.operation === 'insert' : HLC.compare(change.hlc, deletedAt) >= 0
    if (!wins || !change.newData) {
      tally.skipped += 1
      return false
    }
    await rows.insertRow(tx, change)
    await rows.recordColumnVersions(tx, change, change.newData)
    tally.applied += 1
    return true
  }
}
