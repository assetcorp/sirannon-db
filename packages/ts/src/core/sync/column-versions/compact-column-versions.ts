import type { SQLiteConnection } from '../../driver/types.js'
import { CHANGES_TABLE } from '../../internal-tables.js'
import {
  type ConvertedRowDelete,
  deleteNamesOfMissingTables,
  deleteVersionedColumn,
  deleteVersionedTable,
  deleteVersionNames,
  deleteVersions,
  deleteVersionsAfterHlc,
  deleteVersionsBeforeLoggedDeletes,
  deleteVersionsOfColumn,
  deleteVersionsOfMissingTables,
  deleteVersionsOfTable,
  type EarlierVersionsTable,
  type RecordedRowDelete,
  selectDeletedRowIdsWithVersions,
  selectDeletedRowsWithVersions,
  selectFirstVersionedRows,
  selectMaxVersionHlc,
  selectRowDeletesUpToSeq,
  selectRowDeletesWithOlderVersions,
  selectVersionOfMissingTableExists,
  selectVersionOfTableExists,
  updateVersionName,
  type VersionedRow,
  type VersionRange,
} from '../../system-catalog/index.js'
import { EarlierVersionSets } from './earlier-column-versions.js'
import { RowVersionStore } from './row-version-store.js'
import type { Version, VersionWriteMode } from './row-versions.js'
import type { StoredRow } from './stored-row.js'
import type { ColumnVersions, VersionedWrite } from './types.js'

const ROWS_PER_READ = 256
const FEW_COLUMNS = 4

/**
 * Records one version for each row, and a separate version only for a column that differs from it.
 *
 * While Sirannon converts a database, some rows have their versions in the table with one entry for each column. A
 * change to such a row converts it, while a change to many rows covers both tables.
 *
 * @internal
 */
export class CompactColumnVersions implements ColumnVersions {
  private readonly store: RowVersionStore
  private readonly unconverted: EarlierVersionSets | null

  constructor(
    private readonly conn: SQLiteConnection,
    private readonly earlier: EarlierVersionsTable | null,
  ) {
    this.store = new RowVersionStore(conn, earlier)
    this.unconverted = earlier === null ? null : new EarlierVersionSets(conn, earlier)
  }

  async latestHlc(): Promise<string | null> {
    const converted = await selectMaxVersionHlc(this.conn)
    const unconverted = (await this.unconverted?.latestHlc()) ?? null
    if (converted === null || unconverted === null) return converted ?? unconverted
    return converted > unconverted ? converted : unconverted
  }

  async latestRowHlc(row: VersionedRow): Promise<string | null> {
    return (await this.store.row(row)).versions.latestHlc()
  }

  prepare(rows: Iterable<VersionedRow>, notBefore: string | null): Promise<void> {
    return this.store.load(rows, notBefore)
  }

  async recordWrite(write: VersionedWrite, mode: VersionWriteMode): Promise<void> {
    if (write.written.length === 0) return
    const stored = { ...write, written: storedColumns(write) }
    if ((await this.store.row(write, write.version.hlc)).writeSeparately(stored, mode)) return
    const row = await this.store.row(write)
    row.write(stored, mode)
  }

  async recordDeletes(deletes: readonly RecordedRowDelete[]): Promise<void> {
    await this.store.load(deletes.filter(deleted => deleted.followsWrites))
    await this.store.recordDeletes(deletes)
    for (const deleted of deletes) {
      if (!deleted.followsWrites) continue
      const { versions } = await this.store.row(deleted)
      versions.forgetColumns(hlc => hlc === deleted.hlc)
    }
  }

  async recordAbsentDelete(row: VersionedRow, version: Version): Promise<void> {
    await this.store.recordDeletes([{ ...row, ...version }])
  }

  async replaceWithDelete(row: VersionedRow, version: Version): Promise<void> {
    const { versions } = await this.store.row(row)
    versions.forget(() => true)
    versions.recordDelete(version)
  }

  async replaceOlderWithDelete(row: VersionedRow, version: Version): Promise<void> {
    const { versions } = await this.store.row(row)
    versions.forget(hlc => hlc <= version.hlc)
    versions.recordDelete(version)
  }

  flush(): Promise<void> {
    return this.store.flush()
  }

  async deleteAfterHlc(hlc: string): Promise<void> {
    await this.store.flush()
    await deleteVersionsAfterHlc(this.conn, hlc)
    await this.unconverted?.deleteAfterHlc(hlc)
  }

  async deleteAll(): Promise<void> {
    await this.store.flush()
    await deleteVersions(this.conn)
    await deleteVersionNames(this.conn)
    this.store.forgetNames()
    await this.unconverted?.deleteAll()
  }

  async deleteBeforeLoggedDeletes(throughSeq: bigint): Promise<void> {
    if (this.earlier === null) await deleteVersionsBeforeLoggedDeletes(this.conn, CHANGES_TABLE, throughSeq)
    const deletes = await (this.earlier === null
      ? selectRowDeletesWithOlderVersions(this.conn, CHANGES_TABLE, throughSeq)
      : selectRowDeletesUpToSeq(this.conn, CHANGES_TABLE, throughSeq))
    for (let from = 0; from < deletes.length; from += ROWS_PER_READ) {
      const read = deletes.slice(from, from + ROWS_PER_READ)
      await this.store.load(read.flatMap(rowForms))
      for (const deleted of read) {
        const rows: StoredRow[] = []
        for (const form of rowForms(deleted)) rows.push(await this.store.row(form))
        deleteBeforeLoggedDelete(rows, deleted.hlc)
      }
      await this.store.flush()
    }
  }

  /**
   * Deletes each version of a range that is older than its row's latest delete, once the change log holds no change as
   * early as that delete. It also deletes each version of a table that the database does not hold.
   *
   * @param range - The rows to look through.
   * @param oldestLoggedHlc - The earliest timestamp in the change log, or `null` when it holds no stamped change.
   */
  async deleteObsolete(range: VersionRange, oldestLoggedHlc: string | null): Promise<void> {
    const rows = await selectDeletedRowsWithVersions(this.conn, range)
    await this.deleteBeforeDeletes(rows, deletedAt => oldestLoggedHlc === null || deletedAt < oldestLoggedHlc)
    if (!(await selectVersionOfMissingTableExists(this.conn, range, oldestLoggedHlc))) return
    await deleteVersionsOfMissingTables(this.conn, range, oldestLoggedHlc)
    await deleteNamesOfMissingTables(this.conn)
    this.store.forgetNames()
  }

  /**
   * Moves the next rows out of the table with one entry for each column.
   *
   * @param entries - The most versions to read before the last row, which the call always moves whole.
   * @returns `true` when the call moved a row, and `false` once that table is empty.
   */
  async convertNextRows(entries: number): Promise<boolean> {
    if (this.earlier === null) return false
    const rows = await selectFirstVersionedRows(this.conn, this.earlier, entries)
    if (rows.length === 0) return false
    await this.store.load(rows)
    await this.store.flush()
    return true
  }

  async holdsTable(table: string): Promise<boolean> {
    await this.store.flush()
    const versioned = await this.store.names.table(table)
    if (versioned !== null && (await selectVersionOfTableExists(this.conn, versioned.id))) return true
    return (await this.unconverted?.holdsTable(table)) ?? false
  }

  async renameTable(from: string, to: string): Promise<void> {
    await this.store.flush()
    if (from === to || !(await this.holdsTable(from))) return
    const replaced = await this.store.names.table(to)
    if (replaced !== null) await this.deleteTable(replaced.id)
    const renamed = await this.store.names.table(from)
    if (renamed !== null) {
      const rowIds = await selectDeletedRowIdsWithVersions(this.conn, renamed.id)
      await this.deleteBeforeDeletes(
        rowIds.map(rowId => ({ tableName: from, rowId })),
        () => true,
      )
      await updateVersionName(this.conn, renamed.id, to)
    }
    this.store.forgetNames()
    await this.unconverted?.renameTable(from, to)
  }

  async renameColumn(table: string, from: string, to: string): Promise<void> {
    await this.store.flush()
    const versioned = await this.store.names.table(table)
    if (versioned !== null) {
      const columns = [...(await this.store.names.everyColumn(versioned)).byId]
      const renamed = columns.find(([, name]) => sameName(name, from))
      for (const [id, name] of columns) {
        if (id !== renamed?.[0] && sameName(name, to)) await this.deleteColumn(versioned.id, id)
      }
      if (renamed) await updateVersionName(this.conn, renamed[0], to)
      this.store.forgetNames()
    }
    await this.unconverted?.renameColumn(table, from, to)
  }

  async dropColumn(table: string, column: string): Promise<void> {
    await this.store.flush()
    const versioned = await this.store.names.table(table)
    if (versioned !== null) {
      for (const [id, name] of (await this.store.names.everyColumn(versioned)).byId) {
        if (sameName(name, column)) await this.deleteColumn(versioned.id, id)
      }
      this.store.forgetNames()
    }
    await this.unconverted?.dropColumn(table, column)
  }

  async dropTable(table: string): Promise<void> {
    await this.store.flush()
    const versioned = await this.store.names.table(table)
    if (versioned !== null) {
      await this.deleteTable(versioned.id)
      this.store.forgetNames()
    }
    await this.unconverted?.dropTable(table)
  }

  private async deleteBeforeDeletes(
    rows: readonly VersionedRow[],
    covers: (deletedAt: string) => boolean,
  ): Promise<void> {
    for (let from = 0; from < rows.length; from += ROWS_PER_READ) {
      const read = rows.slice(from, from + ROWS_PER_READ)
      await this.store.load(read)
      for (const row of read) {
        const { versions } = await this.store.row(row)
        const deletedAt = versions.deleted?.hlc
        if (deletedAt !== undefined && covers(deletedAt)) versions.forgetColumns(hlc => hlc < deletedAt)
      }
      await this.store.flush()
    }
  }

  private async deleteTable(tableId: number): Promise<void> {
    await deleteVersionsOfTable(this.conn, tableId)
    await deleteVersionedTable(this.conn, tableId)
  }

  private async deleteColumn(tableId: number, columnId: number): Promise<void> {
    await deleteVersionsOfColumn(this.conn, tableId, columnId)
    await deleteVersionedColumn(this.conn, columnId)
  }
}

function rowForms({ tableName, rowId, listedRowId }: ConvertedRowDelete): VersionedRow[] {
  if (listedRowId === null || listedRowId === rowId) return [{ tableName, rowId }]
  return [
    { tableName, rowId },
    { tableName, rowId: listedRowId },
  ]
}

function deleteBeforeLoggedDelete(forms: readonly StoredRow[], deletedAt: string): void {
  let latest: Version | null = null
  for (const { versions } of forms) {
    if (versions.deleted !== null && versions.deleted.hlc > (latest?.hlc ?? '')) latest = versions.deleted
  }
  if (latest === null || latest.hlc < deletedAt) return
  for (const { versions } of forms) {
    if (!versions.holdsColumnBefore(deletedAt)) continue
    versions.recordDelete(latest)
    versions.forgetColumns(hlc => hlc < deletedAt)
  }
}

function storedColumns({ written, tableColumns }: VersionedWrite): readonly string[] {
  if (written.every((column, at) => column === tableColumns[at])) return written
  const stored = written.length > FEW_COLUMNS ? new Set(tableColumns) : null
  if (written.every(column => stored?.has(column) ?? tableColumns.includes(column))) return written
  return [...new Set(written.map(column => tableColumns.find(candidate => sameName(candidate, column)) ?? column))]
}

function sameName(a: string, b: string): boolean {
  return a.toLowerCase() === b.toLowerCase()
}
