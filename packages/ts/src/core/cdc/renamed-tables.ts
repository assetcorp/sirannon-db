import type { SQLiteConnection } from '../driver/types.js'
import { INTERNAL_TABLE_PREFIX } from '../internal-tables.js'
import type { SchemaChange } from '../sync/schema-change.js'
import { selectOrdinaryTableName } from '../system-catalog/schema-objects.js'

/**
 * Holds the two names of one table whose records in Sirannon have to move: the name under which Sirannon stores them,
 * and the table's present name.
 *
 * @internal
 */
export interface RenamedTable {
  readonly from: string
  readonly to: string
}

/**
 * Holds one change to the set of tables in the `main` schema.
 *
 * @internal
 */
export type TableStep =
  | { readonly kind: 'create'; readonly table: string }
  | { readonly kind: 'drop'; readonly table: string }
  | { readonly kind: 'rename'; readonly from: string; readonly to: string }

interface TrackedTable<R> {
  name: string
  records: R | null
  readonly created: boolean
  dropped: boolean
}

/**
 * Returns the table that a schema change creates, drops, or renames in the `main` schema.
 *
 * @param conn - The connection on which SQLite executes the change, after it executes the change.
 * @param change - The change.
 * @returns The step, or `null` for a change to a temporary table and for every other kind of change.
 * @internal
 */
export async function tableStepOf(conn: SQLiteConnection, change: SchemaChange): Promise<TableStep | null> {
  if (change.kind === 'create-table') {
    const table = await selectOrdinaryTableName(conn, change.table)
    return table === null ? null : { kind: 'create', table }
  }
  if (change.kind === 'drop-table') {
    const remaining = await selectOrdinaryTableName(conn, change.table)
    return remaining === null ? { kind: 'drop', table: change.table } : null
  }
  if (change.kind !== 'rename-table') return null
  const to = await selectOrdinaryTableName(conn, change.to)
  const remaining = await selectOrdinaryTableName(conn, change.table)
  if (to === null || (remaining !== null && remaining !== to)) return null
  return { kind: 'rename', from: change.table, to }
}

/**
 * Tracks which records of Sirannon belong to which table while one migration creates, drops, and renames tables.
 *
 * Records follow their table through each rename. A table that the migration puts under the name of a dropped table
 * takes over that table's records, and so does a table that the migration creates and puts under the name of a table
 * that it renames away, so that a rebuilt table keeps its records in either order of the rebuild.
 *
 * @internal
 */
export class RenamedTables<R extends NonNullable<unknown>> {
  private readonly present = new Map<string, TrackedTable<R>>()
  private readonly departed = new Map<string, TrackedTable<R>>()

  /**
   * @param find - Returns the records that Sirannon holds for a table from before the migration, or `null` without any.
   */
  constructor(private readonly find: (table: string) => Promise<R | null>) {}

  /**
   * Records one step once SQLite executes it.
   *
   * @param step - The step from {@link tableStepOf}.
   * @returns A promise that settles once the tracker holds the step.
   */
  async record(step: TableStep): Promise<void> {
    if (step.kind === 'create') return this.create(step.table)
    const from = step.kind === 'rename' ? step.from : step.table
    const table = await this.tableAt(from)
    if (table === undefined) return
    this.present.delete(from.toLowerCase())
    this.departed.set(from.toLowerCase(), table)
    if (step.kind !== 'rename') {
      table.dropped = true
      return
    }
    table.name = step.to
    table.records ??= this.takeOver(step.to, table.created)
    this.present.set(step.to.toLowerCase(), table)
  }

  /**
   * Returns the records of the table that has a given name at present.
   *
   * @param name - The present name, in any letter case.
   * @returns The records, or `null` without any.
   */
  async recordsAt(name: string): Promise<R | null> {
    return (await this.tableAt(name))?.records ?? null
  }

  /**
   * Gives a table different records in place of the ones that it has.
   *
   * @param name - The table's present name.
   * @param records - The records, or `null` for a table without any.
   */
  assign(name: string, records: R | null): void {
    this.present.set(name.toLowerCase(), { name, records, created: false, dropped: false })
  }

  /**
   * Returns every table that has records at present, out of the tables that the migration changes.
   *
   * @returns The present name and the records of each table.
   */
  tablesWithRecords(): { name: string; records: R }[] {
    return [...this.present.values()].flatMap(({ name, records }) => (records === null ? [] : [{ name, records }]))
  }

  /**
   * Returns whether the migration can change which table has a given name.
   *
   * @param name - The name, in any letter case.
   * @returns `true` when a step of the migration refers to the name.
   */
  covers(name: string): boolean {
    return this.present.has(name.toLowerCase()) || this.departed.has(name.toLowerCase())
  }

  private async create(name: string): Promise<void> {
    const key = name.toLowerCase()
    if (this.present.has(key)) return
    const vacated = this.departed.has(key)
    const records = vacated ? this.takeOver(name, true) : await this.find(name)
    this.present.set(key, { name, records, created: vacated || records === null, dropped: false })
  }

  private takeOver(name: string, created: boolean): R | null {
    const previous = this.departed.get(name.toLowerCase())
    if (previous === undefined || !(created || previous.dropped)) return null
    const { records } = previous
    previous.records = null
    return records
  }

  private async tableAt(name: string): Promise<TrackedTable<R> | undefined> {
    const key = name.toLowerCase()
    if (this.present.has(key) || this.departed.has(key)) return this.present.get(key)
    const table = { name, records: await this.find(name), created: false, dropped: false }
    this.present.set(key, table)
    return table
  }
}

/**
 * Returns the tables whose records Sirannon has to store under a new name.
 *
 * @param tables - The tracker, whose records are the name under which Sirannon stores them.
 * @returns The tables, each with both names.
 * @internal
 */
export function movesOf(tables: RenamedTables<string>): RenamedTable[] {
  return tables
    .tablesWithRecords()
    .filter(({ name, records }) => records !== name)
    .map(({ name, records }) => ({ from: records, to: name }))
}

/**
 * Calls `move` for every renamed table, through temporary names when there are several, so that two tables can
 * exchange their names.
 *
 * @param moves - The tables from {@link movesOf}.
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
