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
  upsertLaterVersionEntries,
  upsertVersionEntries,
  type VersionEntry,
  type VersionedRow,
} from '../../system-catalog/index.js'
import { hlcText, type StoredHlc, storedHlc } from './hlc-bytes.js'
import { NO_VERSION, RowVersions, sameVersion, type Version } from './row-versions.js'
import { StoredRow } from './stored-row.js'
import { type VersionedColumns, type VersionedTable, VersionNameCache } from './version-name-cache.js'

const VERSIONLESS_NODE = 0

interface EntryChanges {
  readonly upserts: unknown[][]
  readonly upsertsOverEarlier: unknown[][]
  readonly deletes: unknown[][]
}

/**
 * Reads the versions of rows, and writes back the entries that differ from those in the file.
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
  private lastStored: { text: string; stored: StoredHlc } | undefined
  private lastRead: { entry: VersionEntry; version: Version } | undefined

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
   * @param notBefore - The earliest timestamp among the changes that the caller is about to make, when those changes
   * only need a row's entry from that timestamp on. With `null`, and while the database holds the earlier table, the
   * store reads every entry.
   */
  async load(rows: Iterable<VersionedRow>, notBefore: string | null = null): Promise<void> {
    const missing: StoredRow[] = []
    let from = this.earlier === null ? notBefore : null
    for (const { tableName, rowId } of rows) {
      const key = rowKey(tableName, rowId)
      const held = this.rows.get(key)
      if (held?.covers(notBefore)) continue
      if (held) from = null
      const row = held ?? new StoredRow(tableName, rowId)
      this.rows.set(key, row)
      missing.push(row)
    }
    await this.read(missing, from)
  }

  /**
   * Returns the versions of one row, which the store reads first when it does not hold them. When the store holds only
   * some entries of the row, it reads every entry of every row that it holds, so that one read covers all of them.
   *
   * @param row - The row.
   * @param notBefore - The timestamp of the change that the caller is about to make, or `null` for a change that needs
   * every entry.
   * @returns The row with its versions, which the caller can change until the next {@link RowVersionStore.flush}.
   */
  async row({ tableName, rowId }: VersionedRow, notBefore: string | null = null): Promise<StoredRow> {
    const key = rowKey(tableName, rowId)
    const held = this.rows.get(key)
    if (held?.covers(notBefore)) return held
    await this.load(held ? this.rows.values() : [{ tableName, rowId }], held ? null : notBefore)
    const row = this.rows.get(key) ?? new StoredRow(tableName, rowId)
    this.rows.set(key, row)
    return row
  }

  /**
   * Records the deletes of some rows, each unless a later one is there. The versions of the columns stay.
   *
   * @param deletes - The rows, each with the version of its delete.
   */
  async recordDeletes(deletes: readonly (VersionedRow & Version)[]): Promise<void> {
    if (this.earlier !== null) await this.load(deletes)
    for (const { tableName, rowId, hlc, nodeId } of deletes) {
      const key = rowKey(tableName, rowId)
      const row = this.rows.get(key) ?? new StoredRow(tableName, rowId)
      this.rows.set(key, row)
      row.recordDelete({ hlc, nodeId })
    }
  }

  /** Writes the entries that changed, and forgets every row. */
  async flush(): Promise<void> {
    if (this.rows.size === 0) return
    const changes: EntryChanges = { upserts: [], upsertsOverEarlier: [], deletes: [] }
    const converted: VersionedRow[] = []
    for (const row of this.rows.values()) {
      if (row.unconverted) converted.push(row)
      if (row.readFrom === null) await this.collectEveryEntry(row, changes)
      else await this.collectSeparateEntries(row, changes)
    }
    this.rows.clear()
    if (this.earlier) await deleteColumnVersionsOfRows(this.conn, this.earlier, converted)
    await deleteVersionEntries(this.conn, changes.deletes)
    await upsertVersionEntries(this.conn, changes.upserts)
    await upsertLaterVersionEntries(this.conn, changes.upsertsOverEarlier)
  }

  /** Forgets every table and column that the store has read, because the caller has changed them in the database. */
  forgetNames(): void {
    this.names.clear()
    this.capturedColumns.clear()
    this.lastRead = undefined
  }

  private async read(rows: readonly StoredRow[], notBefore: string | null): Promise<void> {
    const bytes = notBefore === null ? null : storedHlc(notBefore).value
    const from = typeof bytes === 'string' ? null : bytes
    const tables = new Map<string, StoredRow[]>()
    for (const row of rows) {
      const sameTable = tables.get(row.tableName)
      if (sameTable) sameTable.push(row)
      else tables.set(row.tableName, [row])
    }
    for (const [tableName, sameTable] of tables) {
      const table = await this.names.table(tableName)
      if (table) await this.readEntries(table, tableName, sameTable, from)
      if (this.earlier) await this.readEarlierEntries(this.earlier, tableName, sameTable)
      for (const row of sameTable) {
        if (table === null || from === null) row.complete()
        else row.readFrom = notBefore
      }
    }
  }

  private async readEntries(
    table: VersionedTable,
    tableName: string,
    rows: readonly StoredRow[],
    notBefore: Uint8Array | null,
  ): Promise<void> {
    const columns = notBefore === null ? await this.names.everyColumn(table) : null
    for (const row of rows) {
      row.versions = new RowVersions()
      row.tableColumns = columns?.names ?? []
    }
    const rowIds = rows.map(row => row.rowId)
    for (const entry of await selectVersionEntries(this.conn, table.id, rowIds, notBefore)) {
      const row = this.rows.get(rowKey(tableName, entry.rowId))
      if (!row) continue
      const version = await this.versionOf(entry)
      row.entries.set(entry.columnId, { version, lastColumnId: entry.lastColumnId })
      if (entry.columnId === DELETE_ENTRY) row.versions.deleted = version
      else if (entry.columnId === ROW_ENTRY) row.versions.row = version
      else {
        const column = columns?.byId.get(entry.columnId)
        if (column !== undefined) row.versions.columns.set(column, version)
      }
    }
    if (columns) for (const row of rows) markColumnsWithoutVersion(row, columns)
  }

  private async readEarlierEntries(
    earlier: EarlierVersionsTable,
    tableName: string,
    rows: readonly StoredRow[],
  ): Promise<void> {
    const rowIds = rows.map(row => row.rowId)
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
    const captured = new Set(columns)
    for (const row of converted) {
      const removed = [...row.versions.columns.keys()].filter(column => !captured.has(column))
      row.tableColumns = removed.length === 0 ? columns : [...columns, ...removed]
      row.versions.shareCommonestVersion(row.tableColumns)
    }
  }

  private async versionOf(entry: VersionEntry): Promise<Version> {
    if (entry.hlc.length === 0) return NO_VERSION
    if (this.lastRead && sameStoredVersion(this.lastRead.entry, entry)) return this.lastRead.version
    const hlcNode = entry.hlcNode === VERSIONLESS_NODE ? '' : await this.names.nodeName(entry.hlcNode)
    const hlc = hlcText({ value: entry.hlc, nodeId: hlcNode })
    const version = { hlc, nodeId: await this.names.nodeName(entry.node) }
    this.lastRead = { entry, version }
    return version
  }

  private async collectSeparateEntries(row: StoredRow, changes: EntryChanges): Promise<void> {
    const table = await this.names.ensureTable(row.tableName)
    const { separateDelete } = row
    if (separateDelete !== null) {
      changes.upsertsOverEarlier.push([table.id, row.rowId, DELETE_ENTRY, ...(await this.stored(separateDelete)), 0])
    }
    for (const [column, { version, mode }] of row.separateVersions()) {
      const id = await this.names.ensureColumn(table, column)
      const entry = [table.id, row.rowId, id, ...(await this.stored(version)), 0]
      if (mode === 'replace') changes.upserts.push(entry)
      else changes.upsertsOverEarlier.push(entry)
    }
  }

  private async collectEveryEntry(row: StoredRow, changes: EntryChanges): Promise<void> {
    const { versions, entries } = row
    if (versions.empty && entries.size === 0) return
    const table = await this.names.ensureTable(row.tableName)
    const kept = new Set<number>()
    const keep = (columnId: number, version: Version, lastColumnId = 0): Promise<void> => {
      kept.add(columnId)
      return this.collectEntry(row, table, columnId, version, lastColumnId, changes)
    }
    if (versions.deleted !== null) await keep(DELETE_ENTRY, versions.deleted)
    let lastColumnId = 0
    if (versions.row !== null) {
      const stored = entries.get(ROW_ENTRY)
      if (stored && sameVersion(stored.version, versions.row)) lastColumnId = stored.lastColumnId
      for (const column of row.tableColumns) {
        const id = table.columnIds.get(column) ?? (await this.names.ensureColumn(table, column))
        if (id > lastColumnId && !versions.columns.has(column)) lastColumnId = id
      }
      await keep(ROW_ENTRY, versions.row, lastColumnId)
      for (const id of columnsOutside(row, await this.names.everyColumn(table), lastColumnId))
        await keep(id, NO_VERSION)
    }
    for (const [column, version] of versions.columns) {
      const id = table.columnIds.get(column) ?? (await this.names.ensureColumn(table, column))
      if (version !== NO_VERSION || id <= lastColumnId) await keep(id, version)
    }
    for (const columnId of entries.keys()) {
      if (!kept.has(columnId)) changes.deletes.push([table.id, row.rowId, columnId])
    }
  }

  private async collectEntry(
    { rowId, entries }: StoredRow,
    table: VersionedTable,
    columnId: number,
    version: Version,
    lastColumnId: number,
    changes: EntryChanges,
  ): Promise<void> {
    const entry = entries.get(columnId)
    if (entry && entry.lastColumnId === lastColumnId && sameVersion(entry.version, version)) return
    changes.upserts.push([table.id, rowId, columnId, ...(await this.stored(version)), lastColumnId])
  }

  private async stored(version: Version): Promise<unknown[]> {
    if (this.lastStored?.text !== version.hlc) this.lastStored = { text: version.hlc, stored: storedHlc(version.hlc) }
    const { value, nodeId } = this.lastStored.stored
    if (version.hlc === NO_VERSION.hlc) return [value, VERSIONLESS_NODE, VERSIONLESS_NODE]
    const writer = await this.names.ensureNode(version.nodeId)
    return [value, typeof value === 'string' ? writer : await this.names.ensureNode(nodeId), writer]
  }
}

function markColumnsWithoutVersion({ versions, entries }: StoredRow, columns: VersionedColumns): void {
  const lastColumnId = entries.get(ROW_ENTRY)?.lastColumnId
  if (lastColumnId === undefined || lastColumnId >= columns.lastId) return
  for (const [id, column] of columns.byId) {
    if (id > lastColumnId && !versions.columns.has(column)) versions.columns.set(column, NO_VERSION)
  }
}

function columnsOutside(row: StoredRow, columns: VersionedColumns, lastColumnId: number): number[] {
  const { tableColumns, versions } = row
  if (tableColumns.length === columns.names.length) return []
  const known = new Set(tableColumns)
  const outside: number[] = []
  for (const [id, column] of columns.byId) {
    if (id <= lastColumnId && !known.has(column) && !versions.columns.has(column)) outside.push(id)
  }
  return outside
}

function sameStoredVersion(a: VersionEntry, b: VersionEntry): boolean {
  if (a.hlcNode !== b.hlcNode || a.node !== b.node) return false
  if (typeof a.hlc === 'string' || typeof b.hlc === 'string') return a.hlc === b.hlc
  const { hlc } = b
  return a.hlc.length === hlc.length && a.hlc.every((byte, at) => byte === hlc[at])
}

function rowKey(tableName: string, rowId: string): string {
  return `${tableName}\u0000${rowId}`
}
