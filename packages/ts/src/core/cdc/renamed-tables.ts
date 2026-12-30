import type { SQLiteConnection } from '../driver/types.js'
import { INTERNAL_TABLE_PREFIX } from '../internal-tables.js'
import type { SchemaChange } from '../sync/schema-change.js'
import { selectOrdinaryTableName } from '../system-catalog/schema-objects.js'

/**
 * Holds one table that a migration renames: the name before the migration, and the name after it.
 *
 * @internal
 */
export interface RenamedTable {
  readonly from: string
  readonly to: string
}

/**
 * Records which name each table of the `main` schema has after the renames of one migration, so that the rows that
 * Sirannon stores under a table's name can follow the table once the migration ends.
 *
 * @internal
 */
export class RenamedTables {
  private readonly byOriginal = new Map<string, { original: string; current: string | null }>()

  /**
   * Records one schema change once SQLite executes it.
   *
   * @param conn - The connection inside the migration's transaction.
   * @param change - The change.
   * @returns The rename when the change renames a table of the `main` schema, or `null` for every other change.
   */
  async record(conn: SQLiteConnection, change: SchemaChange): Promise<RenamedTable | null> {
    if (change.kind === 'drop-table') {
      const dropped = this.entryAt(change.table)
      if (dropped !== undefined) dropped.current = null
      return null
    }
    if (change.kind !== 'rename-table') return null
    const to = await selectOrdinaryTableName(conn, change.to)
    const remaining = await selectOrdinaryTableName(conn, change.table)
    if (to === null || (remaining !== null && remaining !== to)) return null
    const entry = this.entryAt(change.table)
    const original = change.table.toLowerCase()
    if (entry !== undefined) entry.current = to
    else if (!this.byOriginal.has(original)) this.byOriginal.set(original, { original: change.table, current: to })
    return { from: change.table, to }
  }

  /**
   * Returns the name before the migration of the table that has a given name at present.
   *
   * @param table - The present name, in any letter case.
   * @returns The name before the migration, or `table` when the migration leaves the table's name unchanged.
   */
  originalOf(table: string): string {
    return this.entryAt(table)?.original ?? table
  }

  /**
   * Returns each table whose records in Sirannon have to follow it to a new name. When a migration rebuilds a table
   * under the same name and leaves the renamed copy in the file, the records stay with the rebuilt table.
   *
   * @param conn - The connection inside the migration's transaction, after the migration's last statement.
   * @param hasRecords - Returns whether Sirannon has records under a table's name from before the migration.
   * @returns The tables, each with both names.
   */
  async moves(conn: SQLiteConnection, hasRecords: (table: string) => Promise<boolean>): Promise<RenamedTable[]> {
    const renamed: RenamedTable[] = []
    for (const { original, current } of this.byOriginal.values()) {
      if (current !== null && current !== original && (await hasRecords(original))) {
        renamed.push({ from: original, to: current })
      }
    }
    const targets = new Set(renamed.map(table => table.to.toLowerCase()))
    const moves: RenamedTable[] = []
    for (const table of renamed) {
      const replaced = targets.has(table.from.toLowerCase())
      if (replaced || (await selectOrdinaryTableName(conn, table.from)) === null) moves.push(table)
    }
    return moves
  }

  private entryAt(table: string): { original: string; current: string | null } | undefined {
    const present = table.toLowerCase()
    for (const entry of this.byOriginal.values()) {
      if (entry.current?.toLowerCase() === present) return entry
    }
    return undefined
  }
}

/**
 * Calls `move` for every renamed table, through temporary names when there are several, so that two tables can
 * exchange their names.
 *
 * @param moves - The tables from {@link RenamedTables.moves}.
 * @param move - Moves the rows that Sirannon stores under one name to another name.
 * @returns A promise that settles once every row has its new name.
 * @internal
 */
export async function moveToNewNames(
  moves: readonly RenamedTable[],
  move: (from: string, to: string) => Promise<void>,
): Promise<void> {
  if (moves.length === 1) return move(moves[0].from, moves[0].to)
  const temporaryName = (at: number) => `${INTERNAL_TABLE_PREFIX}renamed_${at}`
  for (const [at, table] of moves.entries()) await move(table.from, temporaryName(at))
  for (const [at, table] of moves.entries()) await move(temporaryName(at), table.to)
}
