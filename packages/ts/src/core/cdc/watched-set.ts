import type { CaptureShape } from './capture-shape.js'
import type { WatchedTableInfo } from './types.js'

/**
 * Holds the tables that a change tracker watches, each under the name that the schema stores, with its capture shape,
 * and finds a table by any letter case of its name, as SQLite does.
 *
 * @internal
 */
export class WatchedSet {
  private readonly byName = new Map<string, WatchedTableInfo>()
  private readonly byFoldedName = new Map<string, string>()
  private namesCache: ReadonlySet<string> | null = null

  /** Returns the number of watched tables. */
  get size(): number {
    return this.byName.size
  }

  /** Returns the stored name of every watched table. */
  get names(): ReadonlySet<string> {
    this.namesCache ??= new Set(this.byName.keys())
    return this.namesCache
  }

  /**
   * Returns the record of one watched table.
   *
   * @param table - The stored name of the table.
   * @returns The record, or `undefined` when the table is not watched.
   */
  get(table: string): WatchedTableInfo | undefined {
    return this.byName.get(table)
  }

  /**
   * Returns the stored name of the watched table that a name refers to, ignoring the case of ASCII letters.
   *
   * @param table - The name to look up.
   * @returns The stored name, or `undefined` when no watched table has that name.
   */
  named(table: string): string | undefined {
    return this.byName.has(table) ? table : this.byFoldedName.get(table.toLowerCase())
  }

  /**
   * Records a table as watched with its capture shape, replacing any record of the same table.
   *
   * @param table - The stored name of the table.
   * @param shape - The capture shape that its triggers record.
   */
  add(table: string, shape: CaptureShape): void {
    this.byName.set(table, { table, shape })
    this.byFoldedName.set(table.toLowerCase(), table)
    this.namesCache = null
  }

  /**
   * Removes a table from the watched set.
   *
   * @param table - The stored name of the table.
   */
  remove(table: string): void {
    this.byName.delete(table)
    this.byFoldedName.delete(table.toLowerCase())
    this.namesCache = null
  }

  /**
   * Returns a function that restores the records that the set holds at this call.
   *
   * @returns The function, which replaces every record of the set.
   */
  restorePoint(): () => void {
    const records = [...this.byName.values()]
    return () => {
      this.byName.clear()
      this.byFoldedName.clear()
      this.namesCache = null
      for (const { table, shape } of records) this.add(table, shape)
    }
  }
}
