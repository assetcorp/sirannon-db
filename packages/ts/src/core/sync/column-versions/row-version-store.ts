import type { SQLiteConnection } from '../../driver/types.js'
import {
  DELETE_ENTRY,
  deleteColumnVersionsOfRows,
  deleteVersionEntries,
  type EarlierVersionsTable,
  ROW_ENTRY,
  ROW_TOMBSTONE_COLUMN,
  selectCapturedColumnNames,
  selectColumnVersionsOfRows,
  selectVersionEntries,
  upsertVersionEntries,
  type VersionedRow,
} from '../../system-catalog/index.js'
import { hlcText, type StoredHlc, storedHlc } from './hlc-bytes.js'
import { NO_VERSION, RowVersions, type Version, versionKey } from './row-versions.js'
import { type VersionedTable, VersionNameCache } from './version-name-cache.js'

const VERSIONLESS_NODE = 0

/**
 * Holds one row that the store has read, together with the entries that the file holds for it.
 *
 * @internal
 */
export interface StoredRow extends VersionedRow {
  readonly versions: RowVersions
  /** Every column of the table, which stays empty until a write to the row lists them. */
  tableColumns: readonly string[]
  /** The version of each entry in the file, by the ID of its column. */
  readonly entries: Map<number, string>
  /** Whether the row has versions in the table with one entry for each column. */
  unconverted: boolean
}

/**
 * Reads the versions of rows, and writes back the entries that changed.
 *
 * When the store reads a row from the table with one entry for each column, its next flush moves that row to the table
 * of row versions.
 *
 * @internal
 */
export class RowVersionStore {
  readonly names: VersionNameCache
  private readonly rows = new Map<string, StoredRow>()
  private readonly capturedColumns = new Map<string, string[]>()
  private lastHlc: { text: string; stored: StoredHlc } | undefined

  constructor(
    private readonly conn: SQLiteConnection,
    private readonly earlier: EarlierVersionsTable | null,
  ) {
    this.names = new VersionNameCache(conn)
  }

  /**
   * Reads the versions of some rows.
   *
   * @param rows - The rows, any of which the store can already hold.
   */
  async load(rows: Iterable<VersionedRow>): Promise<void> {
    const missing = new Map<string, string[]>()
    for (const { tableName, rowId } of rows) {
      if (this.rows.has(rowKey(tableName, rowId))) continue
      this.hold(tableName, rowId)
      const sameTable = missing.get(tableName)
      if (sameTable) sameTable.push(rowId)
      else missing.set(tableName, [rowId])
    }
    for (const [tableName, rowIds] of missing) {
      const table = await this.names.table(tableName)
      if (table) await this.readEntries(tableName, table, rowIds)
      if (this.earlier) await this.readEarlierEntries(this.earlier, tableName, rowIds)
    }
  }

  /**
   * Returns the versions of one row, which the store reads first when it does not hold them.
   *
   * @param row - The row.
   * @returns The row with its versions, which the caller can change until the next {@link RowVersionStore.flush}.
   */
  async row({ tableName, rowId }: VersionedRow): Promise<StoredRow> {
    const key = rowKey(tableName, rowId)
    if (!this.rows.has(key)) await this.load([{ tableName, rowId }])
    return this.rows.get(key) ?? this.hold(tableName, rowId)
  }

  /** Writes the entries that changed, and forgets every row. */
  async flush(): Promise<void> {
    if (this.rows.size === 0) return
    const upserts: unknown[][] = []
    const deletes: unknown[][] = []
    const converted: VersionedRow[] = []
    for (const row of this.rows.values()) {
      if (row.unconverted) converted.push(row)
      await this.collectChanges(row, upserts, deletes)
    }
    this.rows.clear()
    if (this.earlier) await deleteColumnVersionsOfRows(this.conn, this.earlier, converted)
    await deleteVersionEntries(this.conn, deletes)
    await upsertVersionEntries(this.conn, upserts)
  }

  /** Forgets every table and column that the store has read, because the caller has changed them in the database. */
  forgetNames(): void {
    this.names.clear()
    this.capturedColumns.clear()
  }

  private hold(tableName: string, rowId: string): StoredRow {
    const row: StoredRow = {
      tableName,
      rowId,
      versions: new RowVersions(),
      tableColumns: [],
      entries: new Map(),
      unconverted: false,
    }
    this.rows.set(rowKey(tableName, rowId), row)
    return row
  }

  private async collectChanges(row: StoredRow, upserts: unknown[][], deletes: unknown[][]): Promise<void> {
    const { versions, entries } = row
    if (versions.empty && entries.size === 0) return
    const table = await this.names.ensureTable(row.tableName)
    if (versions.row !== null) {
      for (const column of row.tableColumns) {
        if (!table.columnIds.has(column)) await this.names.ensureColumn(table, column)
      }
    }
    const kept = new Set<number>()
    const keep = async (columnId: number, version: Version): Promise<void> => {
      kept.add(columnId)
      if (entries.get(columnId) === versionKey(version)) return
      upserts.push([table.id, row.rowId, columnId, ...(await this.storedVersion(version))])
    }
    if (versions.deleted !== null) await keep(DELETE_ENTRY, versions.deleted)
    if (versions.row !== null) await keep(ROW_ENTRY, versions.row)
    for (const [column, version] of versions.columns) {
      await keep(await this.names.ensureColumn(table, column), version)
    }
    for (const columnId of entries.keys()) {
      if (!kept.has(columnId)) deletes.push([table.id, row.rowId, columnId])
    }
  }

  private async storedVersion(version: Version): Promise<unknown[]> {
    if (this.lastHlc?.text !== version.hlc) this.lastHlc = { text: version.hlc, stored: storedHlc(version.hlc) }
    const { value, nodeId } = this.lastHlc.stored
    if (version.hlc === NO_VERSION.hlc) return [value, VERSIONLESS_NODE, VERSIONLESS_NODE]
    const writer = await this.names.ensureNode(version.nodeId)
    return [value, typeof value === 'string' ? writer : await this.names.ensureNode(nodeId), writer]
  }

  private async readEntries(tableName: string, table: VersionedTable, rowIds: string[]): Promise<void> {
    for (const entry of await selectVersionEntries(this.conn, table.id, rowIds)) {
      const row = this.rows.get(rowKey(tableName, entry.rowId))
      if (!row) continue
      const version = { hlc: hlcText({ value: entry.hlc, nodeId: entry.hlcNode }), nodeId: entry.nodeId }
      row.entries.set(entry.columnId, versionKey(version))
      if (entry.columnId === DELETE_ENTRY) row.versions.deleted = version
      else if (entry.columnId === ROW_ENTRY) row.versions.row = version
      else {
        const column = table.columnNames.get(entry.columnId)
        if (column !== undefined) row.versions.columns.set(column, version)
      }
    }
  }

  private async readEarlierEntries(earlier: EarlierVersionsTable, tableName: string, rowIds: string[]): Promise<void> {
    const converted = new Set<StoredRow>()
    for (const entry of await selectColumnVersionsOfRows(this.conn, earlier, tableName, rowIds)) {
      const row = this.rows.get(rowKey(tableName, entry.rowId))
      if (!row) continue
      row.unconverted = true
      converted.add(row)
      const version = { hlc: entry.hlc, nodeId: entry.nodeId }
      if (entry.columnName === ROW_TOMBSTONE_COLUMN) row.versions.deleted = version
      else row.versions.columns.set(entry.columnName, version)
    }
    if (converted.size === 0) return
    let columns = this.capturedColumns.get(tableName)
    if (columns === undefined) {
      columns = await selectCapturedColumnNames(this.conn, tableName)
      this.capturedColumns.set(tableName, columns)
    }
    for (const row of converted) {
      row.tableColumns = columns
      row.versions.shareCommonestVersion(columns)
    }
  }
}

function rowKey(tableName: string, rowId: string): string {
  return `${tableName}\u0000${rowId}`
}
