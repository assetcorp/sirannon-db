import type { SQLiteConnection } from '../../driver/types.js'
import { CHANGES_TABLE, COLUMN_VERSIONS_TABLE } from '../../internal-tables.js'
import {
  deleteColumnVersions,
  deleteColumnVersionsAfterHlc,
  deleteColumnVersionsBeforeLoggedDeletes,
  deleteColumnVersionsBeforeRowDeletes,
  deleteColumnVersionsOfColumn,
  deleteColumnVersionsOfTable,
  type EarlierVersionsTable,
  prepareDeleteRowColumnVersions,
  prepareDeleteRowColumnVersionsUpToHlc,
  prepareUpsertColumnVersions,
  prepareUpsertNewerColumnVersion,
  type RecordedRowDelete,
  ROW_TOMBSTONE_COLUMN,
  recordRowDeletes,
  selectColumnVersionExists,
  selectConvertedRowDeletesUpToSeq,
  selectMaxColumnVersionHlc,
  selectMaxColumnVersionHlcForRow,
  updateColumnVersionsColumnName,
  updateColumnVersionsTableName,
  type VersionedRow,
} from '../../system-catalog/index.js'
import type { Version, VersionWriteMode } from './row-versions.js'
import type { ColumnVersions, VersionedWrite } from './types.js'

/**
 * Changes many rows at once in the table with one entry for each column, whether Sirannon still writes to that table
 * or converts it into row versions.
 *
 * @internal
 */
export class EarlierVersionSets {
  constructor(
    protected readonly conn: SQLiteConnection,
    private readonly versions: EarlierVersionsTable,
  ) {}

  latestHlc(): Promise<string | null> {
    return selectMaxColumnVersionHlc(this.conn, this.versions)
  }

  deleteAfterHlc(hlc: string): Promise<void> {
    return deleteColumnVersionsAfterHlc(this.conn, this.versions, hlc)
  }

  deleteAll(): Promise<void> {
    return deleteColumnVersions(this.conn, this.versions)
  }

  holdsTable(table: string): Promise<boolean> {
    return selectColumnVersionExists(this.conn, this.versions, table)
  }

  renameTable(from: string, to: string): Promise<void> {
    return updateColumnVersionsTableName(this.conn, this.versions, from, to)
  }

  renameColumn(table: string, from: string, to: string): Promise<void> {
    return updateColumnVersionsColumnName(this.conn, this.versions, table, from, to)
  }

  dropColumn(table: string, column: string): Promise<void> {
    return deleteColumnVersionsOfColumn(this.conn, this.versions, table, column)
  }

  dropTable(table: string): Promise<void> {
    return deleteColumnVersionsOfTable(this.conn, this.versions, table)
  }
}

/**
 * Records the versions in the table with one entry for each column, which a group with page replication keeps while
 * a member can belong to a release from before row versions.
 *
 * @internal
 */
export class EarlierColumnVersions extends EarlierVersionSets implements ColumnVersions {
  private readonly upserts: Record<VersionWriteMode, ReturnType<typeof prepareUpsertColumnVersions>>

  constructor(conn: SQLiteConnection) {
    super(conn, COLUMN_VERSIONS_TABLE)
    this.upserts = {
      newer: prepareUpsertColumnVersions(conn, 'newer'),
      replace: prepareUpsertColumnVersions(conn, 'replace'),
    }
  }

  latestRowHlc({ tableName, rowId }: VersionedRow): Promise<string | null> {
    return selectMaxColumnVersionHlcForRow(this.conn, tableName, rowId)
  }

  async prepare(): Promise<void> {}

  recordWrite({ tableName, rowId, written, version }: VersionedWrite, mode: VersionWriteMode): Promise<void> {
    return this.upserts[mode](tableName, rowId, written, version.hlc, version.nodeId)
  }

  recordDeletes(deletes: readonly RecordedRowDelete[]): Promise<void> {
    return recordRowDeletes(this.conn, deletes)
  }

  async recordAbsentDelete({ tableName, rowId }: VersionedRow, version: Version): Promise<void> {
    const stmt = await prepareUpsertNewerColumnVersion(this.conn)
    await stmt.run(tableName, rowId, ROW_TOMBSTONE_COLUMN, version.hlc, version.nodeId)
  }

  async replaceWithDelete(row: VersionedRow, version: Version): Promise<void> {
    const remove = await prepareDeleteRowColumnVersions(this.conn)
    await remove.run(row.tableName, row.rowId)
    await this.recordAbsentDelete(row, version)
  }

  async replaceOlderWithDelete(row: VersionedRow, version: Version): Promise<void> {
    const remove = await prepareDeleteRowColumnVersionsUpToHlc(this.conn)
    await remove.run(row.tableName, row.rowId, version.hlc)
    await this.recordAbsentDelete(row, version)
  }

  async flush(): Promise<void> {}

  async renameTable(from: string, to: string): Promise<void> {
    if (await this.holdsTable(from)) await super.renameTable(from, to)
  }

  async deleteBeforeLoggedDeletes(throughSeq: bigint): Promise<void> {
    await deleteColumnVersionsBeforeLoggedDeletes(this.conn, CHANGES_TABLE, throughSeq)
    const converted = await selectConvertedRowDeletesUpToSeq(this.conn, CHANGES_TABLE, throughSeq)
    await deleteColumnVersionsBeforeRowDeletes(this.conn, converted)
  }
}
