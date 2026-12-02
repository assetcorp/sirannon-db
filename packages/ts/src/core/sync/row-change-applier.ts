import type { SQLiteConnection } from '../driver/types.js'
import { isReservedIdentifier } from '../internal-tables.js'
import type { ApplyTally } from './batch-applier-options.js'
import { resolveConflict } from './conflict/resolve-conflict.js'
import { BatchValidationError } from './errors.js'
import { HLC } from './hlc.js'
import type { RowWriter } from './row-writer.js'
import type { ConflictResolver, ReplicationChange } from './types.js'

export class RowChangeApplier {
  constructor(
    private readonly rows: RowWriter,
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
    const existingRow = await this.rows.findExistingRow(tx, change)

    if (existingRow === undefined) {
      if (await this.applyToAbsentRow(tx, change, tally)) tally.writtenRows.add(rowKey)
      return
    }

    if (tally.writtenRows.has(rowKey) || (tally.priorRows && (await tally.priorRows.has(rowKey)))) {
      await this.rows.applyAfterSameTransaction(tx, change, existingRow)
      tally.applied += 1
      return
    }

    tally.conflicts += 1
    const localHlc = await this.rows.getLocalHlcForRow(tx, change.table, change.rowId)

    const localChange: ReplicationChange = {
      table: change.table,
      operation: 'update',
      rowId: change.rowId,
      primaryKey: change.primaryKey,
      hlc: localHlc ?? '',
      txId: '',
      nodeId: this.localNodeId,
      newData: existingRow,
      oldData: null,
    }

    const resolution = await resolveConflict(resolver, {
      table: change.table,
      rowId: change.rowId,
      localChange,
      remoteChange: change,
      localHlc,
      remoteHlc: change.hlc,
    })

    if (resolution.action === 'accept_remote') {
      await this.rows.applyRemoteChange(tx, change)
      await this.rows.recordColumnVersions(tx, change, change.newData)
    } else if (resolution.action === 'merge' && resolution.mergedData) {
      await this.rows.applyMergedData(tx, change, resolution.mergedData)
      await this.rows.recordColumnVersions(tx, change, resolution.mergedData)
    } else {
      tally.skipped += 1
      return
    }
    tally.applied += 1
    tally.writtenRows.add(rowKey)
  }

  private async applyToAbsentRow(tx: SQLiteConnection, change: ReplicationChange, tally: ApplyTally): Promise<boolean> {
    if (change.operation === 'delete') {
      await this.rows.recordTombstone(tx, change)
      tally.applied += 1
      return true
    }
    const deletedAt = await this.rows.getAbsentRowHlc(tx, change.table, change.rowId)
    const wins = deletedAt === null ? change.operation === 'insert' : HLC.compare(change.hlc, deletedAt) >= 0
    if (!wins || !change.newData) {
      tally.skipped += 1
      return false
    }
    await this.rows.insertRow(tx, change)
    await this.rows.recordColumnVersions(tx, change, change.newData)
    tally.applied += 1
    return true
  }
}
