/**
 * Holds the version of one column or of one row's delete: the timestamp of its last write, and the node that made it.
 *
 * @internal
 */
export interface Version {
  readonly hlc: string
  readonly nodeId: string
}

/**
 * Says whether a write replaces every version, or only the versions with an earlier timestamp.
 *
 * @internal
 */
export type VersionWriteMode = 'replace' | 'newer'

/**
 * Marks a column that has no version in a row whose other columns share the row's version.
 *
 * @internal
 */
export const NO_VERSION: Version = { hlc: '', nodeId: '' }

/**
 * Holds the versions of one row, with one version for the whole row and a separate version for each column that
 * differs from it.
 *
 * @internal
 */
export class RowVersions {
  /** The version of every column that `columns` leaves out, or `null` when those columns have none. */
  row: Version | null = null
  /** The version of the row's latest delete. A later write to the row leaves it in place. */
  deleted: Version | null = null
  readonly columns = new Map<string, Version>()

  /** Returns `true` when no column has a version and the row has no delete. */
  get empty(): boolean {
    return this.row === null && this.deleted === null && this.columns.size === 0
  }

  /** Returns the latest timestamp among the versions of the row, or `null` when it has none. */
  latestHlc(): string | null {
    let latest = ''
    for (const version of [this.row, this.deleted, ...this.columns.values()]) {
      if (version !== null && version.hlc > latest) latest = version.hlc
    }
    return latest === '' ? null : latest
  }

  /**
   * Records a write to some columns.
   *
   * @param written - The columns that the write changed.
   * @param tableColumns - Every column of the table.
   * @param version - The version of the write.
   * @param mode - Which versions the write replaces.
   */
  write(written: readonly string[], tableColumns: readonly string[], version: Version, mode: VersionWriteMode): void {
    let changed = false
    for (const column of written) {
      const current = this.columns.get(column) ?? this.row
      if (mode === 'newer' && current !== null && version.hlc <= current.hlc) continue
      this.columns.set(column, version)
      changed = true
    }
    if (changed) this.shareCommonestVersion(tableColumns)
  }

  /**
   * Records a delete of the row unless a later one is there. The versions of the columns stay.
   *
   * @param version - The version of the delete.
   */
  recordDelete(version: Version): void {
    if (this.deleted === null || version.hlc > this.deleted.hlc) this.deleted = version
  }

  /**
   * Returns whether a column has a version from before a timestamp.
   *
   * @param hlc - The timestamp.
   * @returns `true` when at least one column has such a version.
   */
  holdsColumnBefore(hlc: string): boolean {
    if (this.row !== null && this.row.hlc < hlc) return true
    for (const version of this.columns.values()) {
      if (version.hlc !== NO_VERSION.hlc && version.hlc < hlc) return true
    }
    return false
  }

  /**
   * Forgets the versions of the columns whose timestamp meets a condition.
   *
   * @param obsolete - Returns `true` for a timestamp to forget.
   */
  forgetColumns(obsolete: (hlc: string) => boolean): void {
    const forgetsRow = this.row !== null && obsolete(this.row.hlc)
    if (forgetsRow) this.row = null
    for (const [column, { hlc }] of this.columns) {
      if (hlc !== NO_VERSION.hlc && !obsolete(hlc)) continue
      if (this.row === null) this.columns.delete(column)
      else this.columns.set(column, NO_VERSION)
    }
  }

  /**
   * Forgets every version of the row whose timestamp meets a condition, that of its delete included.
   *
   * @param obsolete - Returns `true` for a timestamp to forget.
   */
  forget(obsolete: (hlc: string) => boolean): void {
    this.forgetColumns(obsolete)
    if (this.deleted !== null && obsolete(this.deleted.hlc)) this.deleted = null
  }

  /**
   * Gives the row the version that most of its columns have, so that the fewest columns need a separate version.
   *
   * @param tableColumns - Every column of the table.
   */
  shareCommonestVersion(tableColumns: readonly string[]): void {
    const previous = this.row ?? NO_VERSION
    const counts = new Map<string, { version: Version; count: number }>()
    const count = (version: Version): void => {
      const key = versionKey(version)
      const counted = counts.get(key)
      if (counted) counted.count++
      else counts.set(key, { version, count: 1 })
    }
    for (const version of this.columns.values()) count(version)
    for (const column of tableColumns) if (!this.columns.has(column)) count(previous)

    let common = previous
    let most = counts.get(versionKey(previous))?.count ?? 0
    for (const { version, count } of counts.values()) {
      if (count <= most) continue
      common = version
      most = count
    }
    const commonKey = versionKey(common)
    if (commonKey !== versionKey(previous)) {
      for (const column of tableColumns) if (!this.columns.has(column)) this.columns.set(column, previous)
    }
    for (const [column, version] of this.columns) if (versionKey(version) === commonKey) this.columns.delete(column)
    this.row = common.hlc === NO_VERSION.hlc ? null : common
  }
}

/**
 * Returns a text that two versions share only when both their timestamps and their nodes match.
 *
 * @param version - The version.
 * @returns The text.
 * @internal
 */
export function versionKey({ hlc, nodeId }: Version): string {
  return `${hlc}\u0000${nodeId}`
}
