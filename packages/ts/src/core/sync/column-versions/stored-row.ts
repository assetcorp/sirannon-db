import type { VersionedRow } from '../../system-catalog/index.js'
import { NO_VERSION, RowVersions, type Version, type VersionWriteMode } from './row-versions.js'
import type { VersionedWrite } from './types.js'

/**
 * Holds one version as the file stores it.
 *
 * @internal
 */
export interface StoredEntry {
  readonly version: Version
  /** In a row's entry, the highest ID among the columns that share its version, and 0 in every other entry. */
  readonly lastColumnId: number
}

/**
 * Holds the version that a write gives to one column, for an entry whose version in the file the store has not read.
 *
 * @internal
 */
export interface SeparateVersion {
  readonly version: Version
  readonly mode: VersionWriteMode
}

const NOTHING_READ = '\uffff'

interface SeparateWrite {
  readonly write: VersionedWrite
  readonly mode: VersionWriteMode
}

/**
 * Holds one row that the store has read, together with the entries that the file holds for it.
 *
 * @internal
 */
export class StoredRow implements VersionedRow {
  /** The versions of the row, which lack those of its columns and of its delete until the store has read every entry. */
  versions = new RowVersions()
  /** The columns to which the versions apply, where a column without a separate version shares that of the row. */
  tableColumns: readonly string[] = []
  /** The entries that the store has read from the file, by the ID of their column. */
  readonly entries = new Map<number, StoredEntry>()
  /**
   * The timestamp from which the store has read the row's entry, or `null` when it has read every entry of the row. No
   * change is as late as the timestamp of a row that the store has yet to read.
   */
  readFrom: string | null = NOTHING_READ
  /** Whether the row has versions in the table with one entry for each column. */
  unconverted = false
  private writes: SeparateWrite[] = []
  private latestDelete: Version | null = null

  constructor(
    readonly tableName: string,
    readonly rowId: string,
  ) {}

  /**
   * Returns whether the store has read what a change to the row needs.
   *
   * @param notBefore - The timestamp of a change that only looks for later entries, or `null` for a change that needs
   * every entry.
   * @returns `true` when the row holds those entries.
   */
  covers(notBefore: string | null): boolean {
    return this.readFrom === null || (notBefore !== null && notBefore >= this.readFrom)
  }

  /**
   * Records a write, once the store has read every entry of the row.
   *
   * @param write - The write.
   * @param mode - Which versions the write replaces.
   */
  write({ written, tableColumns, version }: VersionedWrite, mode: VersionWriteMode): void {
    const known = this.tableColumns
    this.tableColumns = joinColumns(joinColumns(known, tableColumns), written)
    if (this.versions.row !== null) {
      for (const column of this.tableColumns.slice(known.length)) this.versions.columns.set(column, NO_VERSION)
    }
    this.versions.write(written, this.tableColumns, version, mode)
    this.versions.forgetUnsharedRow(this.tableColumns)
  }

  /**
   * Records a write to less than half of the columns, for which the store needs no other entry of the row.
   *
   * @param write - The write.
   * @param mode - Which versions the write replaces.
   * @returns `false` when the write needs every entry of the row.
   */
  writeSeparately(write: VersionedWrite, mode: VersionWriteMode): boolean {
    const { written, tableColumns, version } = write
    if (this.readFrom === null || version.hlc < this.readFrom || written.length * 2 >= tableColumns.length) return false
    const { row } = this.versions
    if (row !== null && version.hlc <= row.hlc) return false
    this.writes.push({ write, mode })
    return true
  }

  /**
   * Records a delete of the row unless a later one is there. The versions of the columns stay.
   *
   * @param version - The version of the delete.
   */
  recordDelete(version: Version): void {
    if (this.readFrom === null) this.versions.recordDelete(version)
    else if (this.latestDelete === null || version.hlc > this.latestDelete.hlc) this.latestDelete = version
  }

  /** The delete to record unless the file holds a later one, or `null` when the versions include it. */
  get separateDelete(): Version | null {
    return this.latestDelete
  }

  /** Returns each column that the separate writes change, with the version that they give to it. */
  separateVersions(): Iterable<readonly [string, SeparateVersion]> {
    if (this.writes.length === 0) return []
    if (this.writes.length === 1) {
      const [{ write, mode }] = this.writes
      const separate = { version: write.version, mode }
      return write.written.map(column => [column, separate] as const)
    }
    const versions = new Map<string, SeparateVersion>()
    for (const { write, mode } of this.writes) {
      const { version } = write
      for (const column of write.written) {
        const earlier = versions.get(column)
        if (earlier === undefined || mode === 'replace') versions.set(column, { version, mode })
        else if (version.hlc > earlier.version.hlc) versions.set(column, { version, mode: earlier.mode })
      }
    }
    return versions
  }

  /** Applies the separate changes to the versions, once the store has read every entry of the row. */
  complete(): void {
    this.readFrom = null
    this.versions.forgetUnsharedRow(this.tableColumns)
    for (const { write, mode } of this.writes) this.write(write, mode)
    if (this.latestDelete !== null) this.versions.recordDelete(this.latestDelete)
    this.writes = []
    this.latestDelete = null
  }
}

function joinColumns(columns: readonly string[], others: readonly string[]): readonly string[] {
  if (columns.length === 0) return others
  if (others.every((column, at) => column === columns[at])) return columns
  const known = new Set(columns)
  const missing = others.filter(column => !known.has(column))
  return missing.length === 0 ? columns : [...columns, ...missing]
}
