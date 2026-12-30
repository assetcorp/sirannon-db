import type { SQLiteConnection } from '../driver/types.js'
import {
  prepareDeleteRowColumnVersions,
  prepareUpsertColumnVersions,
  prepareUpsertNewerColumnVersion,
  selectMaxColumnVersionHlcForRow,
  selectMaxRowChangeHlc,
} from '../system-catalog/index.js'
import { canonicaliseForChecksum } from './canonicalise.js'
import { HLC } from './hlc.js'
import { keyBinding, lookupData, type RowKey, rowKeyMatch } from './row-identity.js'
import { findRowByPk } from './row-lookup.js'
import type { ReplicationChange } from './types.js'
import { IDENTIFIER_RE, validateIdentifier } from './validators.js'

export const ROW_TOMBSTONE_COLUMN = ''

export class RowWriter {
  constructor(
    private readonly key: RowKey,
    private readonly changesTable: string,
  ) {}

  async findExistingRow(tx: SQLiteConnection, change: ReplicationChange): Promise<Record<string, unknown> | undefined> {
    if (!IDENTIFIER_RE.test(change.table)) return undefined

    return findRowByPk(tx, change.table, this.key, lookupData(change, this.key))
  }

  async getLocalHlcForRow(tx: SQLiteConnection, table: string, rowId: string): Promise<string | null> {
    const versioned = await selectMaxColumnVersionHlcForRow(tx, table, rowId)
    const logged = await selectMaxRowChangeHlc(tx, this.changesTable, table, rowId)

    if (versioned === null) return logged
    if (logged === null) return versioned
    return HLC.compare(logged, versioned) > 0 ? logged : versioned
  }

  getAbsentRowHlc(tx: SQLiteConnection, table: string, rowId: string): Promise<string | null> {
    return selectMaxColumnVersionHlcForRow(tx, table, rowId)
  }

  async recordTombstone(tx: SQLiteConnection, change: ReplicationChange): Promise<void> {
    const stmt = await prepareUpsertNewerColumnVersion(tx)
    await stmt.run(change.table, change.rowId, ROW_TOMBSTONE_COLUMN, change.hlc, change.nodeId)
  }

  async retireKey(tx: SQLiteConnection, change: ReplicationChange, oldId: string): Promise<void> {
    const remove = await prepareDeleteRowColumnVersions(tx)
    await remove.run(change.table, oldId)
    await this.recordTombstone(tx, { ...change, rowId: oldId })
  }

  async insertRow(tx: SQLiteConnection, change: ReplicationChange): Promise<void> {
    if (!change.newData) return

    const data = this.key.aliases.length
      ? { ...this.writableData(change.newData), ...lookupData(change, this.key) }
      : change.newData
    const columns = Object.keys(data).filter(validateIdentifier)
    if (columns.length === 0) return

    const placeholders = columns.map(() => '?').join(', ')
    const colNames = columns.map(c => `"${c}"`).join(', ')
    const values = columns.map(c => (this.key.columns.includes(c) ? keyBinding(data[c]) : data[c]))

    const stmt = await tx.prepare(`INSERT INTO "${change.table}" (${colNames}) VALUES (${placeholders})`)
    await stmt.run(...values)
  }

  private writableData(data: Record<string, unknown>): Record<string, unknown> {
    if (!this.key.aliases.length) return data
    return Object.fromEntries(Object.entries(data).filter(([col]) => !this.key.aliases.includes(col.toLowerCase())))
  }

  async applyRemoteChange(tx: SQLiteConnection, change: ReplicationChange): Promise<void> {
    if (change.operation === 'delete') {
      await this.deleteRow(tx, change)
      return
    }

    if (!change.newData) return

    const match = await rowKeyMatch(tx, this.key, change.table)
    const pkColumns = match.columns
    const sourceData = this.writableData(change.newData)
    const wherePkSource = lookupData(change, this.key)

    const setClauses: string[] = []
    const setValues: unknown[] = []

    const pkSet = new Set(pkColumns)

    for (const [col, val] of Object.entries(sourceData)) {
      if (!validateIdentifier(col)) continue
      if (pkSet.has(col) && canonicaliseForChecksum(val) === canonicaliseForChecksum(wherePkSource[col])) continue
      setClauses.push(`"${col}" = ?`)
      setValues.push(pkSet.has(col) ? keyBinding(val) : val)
    }

    if (setClauses.length === 0 || !pkColumns.length) return
    const stmt = await tx.prepare(`UPDATE "${change.table}" SET ${setClauses.join(', ')} WHERE ${match.predicate}`)
    await stmt.run(...setValues, ...pkColumns.map(col => keyBinding(wherePkSource[col])))
  }

  async applyAfterSameTransaction(
    tx: SQLiteConnection,
    change: ReplicationChange,
    existingRow: Record<string, unknown>,
  ): Promise<void> {
    if (change.operation === 'delete' || !change.newData) {
      await this.applyRemoteChange(tx, change)
      await this.recordColumnVersions(tx, change, null)
      return
    }
    const before = change.oldData
    const changed: Record<string, unknown> = {}
    for (const [column, value] of Object.entries(change.newData)) {
      if (before === null || canonicaliseForChecksum(value) !== canonicaliseForChecksum(before[column])) {
        changed[column] = value
      }
    }
    await this.applyRemoteChange(tx, { ...change, newData: { ...existingRow, ...changed } })
    await this.recordColumnVersions(tx, change, changed)
  }

  async deleteRow(tx: SQLiteConnection, change: ReplicationChange): Promise<void> {
    const match = await rowKeyMatch(tx, this.key, change.table)
    const pkColumns = match.columns
    const sourceData = lookupData(change, this.key)

    if (!pkColumns.length) return
    const stmt = await tx.prepare(`DELETE FROM "${change.table}" WHERE ${match.predicate}`)
    await stmt.run(...pkColumns.map(col => keyBinding(sourceData[col])))
  }

  async recordColumnVersions(
    tx: SQLiteConnection,
    change: ReplicationChange,
    data: Record<string, unknown> | null,
  ): Promise<void> {
    if (change.operation === 'delete') {
      const delStmt = await prepareDeleteRowColumnVersions(tx)
      await delStmt.run(change.table, change.rowId)
      await this.recordTombstone(tx, change)
      return
    }

    if (!data) return

    const upsert = prepareUpsertColumnVersions(tx, 'replace')
    await upsert(change.table, change.rowId, Object.keys(data).filter(validateIdentifier), change.hlc, change.nodeId)
  }
}
