import type { SQLiteConnection } from '../driver/types.js'
import { selectMaxRowChangeHlc } from '../system-catalog/index.js'
import { canonicaliseForChecksum } from './canonicalise.js'
import type { VersionWriteMode } from './column-versions/row-versions.js'
import type { ColumnVersions } from './column-versions/types.js'
import { HLC } from './hlc.js'
import { keyBinding, lookupData, type RowKey, rowKeyMatch, spelledRealColumns } from './row-identity.js'
import { findRowByPk } from './row-lookup.js'
import type { ReplicationChange } from './types.js'
import { IDENTIFIER_RE, validateIdentifier } from './validators.js'

function valueSql(column: string, reals: Set<string> | null): string {
  return reals?.has(column) ? 'CAST(? AS REAL)' : '?'
}

function sameValue(a: unknown, b: unknown): boolean {
  return canonicaliseForChecksum(a) === canonicaliseForChecksum(b)
}

function changedValues({ oldData, newData }: ReplicationChange): Record<string, unknown> {
  const changed: Record<string, unknown> = Object.create(null)
  for (const [column, value] of Object.entries(newData ?? {})) {
    if (oldData === null || !sameValue(value, oldData[column])) changed[column] = value
  }
  return changed
}

export class RowWriter {
  constructor(
    private readonly key: RowKey,
    private readonly changesTable: string,
    private readonly versions: ColumnVersions,
  ) {}

  async findExistingRow(tx: SQLiteConnection, change: ReplicationChange): Promise<Record<string, unknown> | undefined> {
    if (!IDENTIFIER_RE.test(change.table)) return undefined

    return findRowByPk(tx, change.table, this.key, lookupData(change, this.key))
  }

  async getLocalHlcForRow(tx: SQLiteConnection, table: string, rowId: string): Promise<string | null> {
    const versioned = await this.versions.latestRowHlc({ tableName: table, rowId })
    const logged = await selectMaxRowChangeHlc(tx, this.changesTable, table, rowId)

    if (versioned === null) return logged
    if (logged === null) return versioned
    return HLC.compare(logged, versioned) > 0 ? logged : versioned
  }

  getAbsentRowHlc(table: string, rowId: string): Promise<string | null> {
    return this.versions.latestRowHlc({ tableName: table, rowId })
  }

  recordTombstone({ table, rowId, hlc, nodeId }: ReplicationChange): Promise<void> {
    return this.versions.recordAbsentDelete({ tableName: table, rowId }, { hlc, nodeId })
  }

  retireKey({ table, hlc, nodeId }: ReplicationChange, oldId: string): Promise<void> {
    return this.versions.replaceWithDelete({ tableName: table, rowId: oldId }, { hlc, nodeId })
  }

  async insertRow(tx: SQLiteConnection, change: ReplicationChange): Promise<void> {
    if (!change.newData) return

    const data = this.key.aliases.length
      ? { ...this.writableData(change.newData), ...lookupData(change, this.key) }
      : change.newData
    const columns = Object.keys(data).filter(validateIdentifier)
    if (columns.length === 0) return

    const reals = spelledRealColumns(this.key, data, change.rowId)
    const placeholders = columns.map(c => valueSql(c, reals)).join(', ')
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
    const reals = spelledRealColumns(this.key, sourceData, change.rowId)

    for (const [col, val] of Object.entries(sourceData)) {
      if (!validateIdentifier(col)) continue
      if (pkSet.has(col) && canonicaliseForChecksum(val) === canonicaliseForChecksum(wherePkSource[col])) continue
      setClauses.push(`"${col}" = ${valueSql(col, reals)}`)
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
      await this.recordColumnVersions(change, null)
      return
    }
    const changed = changedValues(change)
    await this.applyRemoteChange(tx, { ...change, newData: { ...existingRow, ...changed } })
    await this.recordColumnVersions(change, changed)
  }

  async deleteRow(tx: SQLiteConnection, change: ReplicationChange): Promise<void> {
    const match = await rowKeyMatch(tx, this.key, change.table)
    const pkColumns = match.columns
    const sourceData = lookupData(change, this.key)

    if (!pkColumns.length) return
    const stmt = await tx.prepare(`DELETE FROM "${change.table}" WHERE ${match.predicate}`)
    await stmt.run(...pkColumns.map(col => keyBinding(sourceData[col])))
  }

  async recordColumnVersions(change: ReplicationChange, data: Record<string, unknown> | null): Promise<void> {
    if (change.operation === 'delete') return this.retireKey(change, change.rowId)
    if (data) await this.recordWrite(change, Object.keys(data), 'replace')
  }

  async recordMergedColumnVersions(
    change: ReplicationChange,
    stored: Record<string, unknown>,
    merged: Record<string, unknown>,
  ): Promise<void> {
    const changed = changedValues(change)
    const written = Object.keys(merged).filter(column => {
      const value = merged[column]
      return !sameValue(value, stored[column]) || (column in changed && sameValue(value, changed[column]))
    })
    await this.recordWrite(change, written, 'newer')
  }

  private async recordWrite(change: ReplicationChange, columns: string[], mode: VersionWriteMode): Promise<void> {
    const { table: tableName, rowId, hlc, nodeId } = change
    const written = columns.filter(validateIdentifier)
    const tableColumns = this.key.captured
    await this.versions.recordWrite({ tableName, rowId, written, tableColumns, version: { hlc, nodeId } }, mode)
  }
}
