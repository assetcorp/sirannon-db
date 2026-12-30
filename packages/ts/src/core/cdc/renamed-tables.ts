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

/**
 * Holds the calls through which {@link RenamedTables} reads the records of a table and keeps them in step with it.
 *
 * @internal
 */
export interface TableRecordsAccess<R> {
  /** Returns the records that Sirannon holds for a table from before the migration, or `null` without any. */
  find(table: string): Promise<R | null>
  /** Has the records refer to a column of their table by its new name. */
  renameColumn?(records: R, from: string, to: string): Promise<void> | void
}

interface TrackedTable {
  name: string
  readonly created: boolean
  readonly columnRenames: [from: string, to: string][]
}

interface HeldRecords<R> {
  readonly records: R
  readonly originalName: string
  lastName: string
  table: TrackedTable | null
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
 * Records follow their table through each rename for as long as the table exists. Once the migration drops the table,
 * its records move to the table that has its original name, or else to the table that has its last name, unless that
 * table has separate records. A rebuilt table therefore keeps its records whether the migration copies the rows into
 * the new table before or after it renames the old one.
 *
 * @internal
 */
export class RenamedTables<R extends NonNullable<unknown>> {
  private readonly present = new Map<string, TrackedTable>()
  private readonly mentioned = new Set<string>()
  private held: HeldRecords<R>[] = []

  /**
   * @param access - The calls that read the records and keep them in step.
   * @param existing - The tables that exist before the migration, in lower case, which
   * {@link RenamedTables.replacements} leaves out.
   */
  constructor(
    private readonly access: TableRecordsAccess<R>,
    private readonly existing: ReadonlySet<string> = new Set(),
  ) {}

  /**
   * Records one step once SQLite executes it.
   *
   * @param step - The step from {@link tableStepOf}.
   * @returns A promise that settles once the tracker holds the step.
   */
  async record(step: TableStep): Promise<void> {
    if (step.kind === 'create') await this.tableAt(step.table, true)
    else {
      const from = step.kind === 'rename' ? step.from : step.table
      const table = await this.tableAt(from)
      if (table === undefined) return
      this.present.delete(from.toLowerCase())
      if (step.kind === 'rename') {
        table.name = step.to
        this.place(table)
      } else {
        const entry = this.held.find(candidate => candidate.table === table)
        if (entry !== undefined) Object.assign(entry, { table: null, lastName: table.name })
      }
    }
    await this.moveFromDroppedTables()
  }

  /**
   * Records that the migration renames a column.
   *
   * @param name - The present name of the column's table, in any letter case.
   * @param from - The column's name before the rename.
   * @param to - The column's name after the rename.
   * @returns A promise that settles once the records of the table refer to the new name.
   */
  async renameColumn(name: string, from: string, to: string): Promise<void> {
    const table = await this.tableAt(name)
    const entry = this.held.find(candidate => candidate.table === table)
    if (entry !== undefined) await this.access.renameColumn?.(entry.records, from, to)
    else table?.columnRenames.push([from, to])
  }

  /**
   * Returns the records of the table that has a given name at present.
   *
   * @param name - The present name, in any letter case.
   * @returns The records, or `null` without any.
   */
  async recordsAt(name: string): Promise<R | null> {
    const table = await this.tableAt(name)
    return this.held.find(entry => entry.table === table)?.records ?? null
  }

  /**
   * Gives a table different records in place of the ones that it has.
   *
   * @param name - The table's present name.
   * @param records - The records, or `null` for a table without any.
   */
  assign(name: string, records: R | null): void {
    const key = name.toLowerCase()
    const table = this.present.get(key) ?? { name, created: false, columnRenames: [] }
    this.place(table)
    this.held = this.held.filter(
      entry => entry.table !== table && (entry.table !== null || entry.originalName.toLowerCase() !== key),
    )
    if (records !== null) this.held.push({ records, originalName: name, lastName: name, table })
  }

  /**
   * Returns every table that has records at present, out of the tables that the migration changes.
   *
   * @returns The present name and the records of each table, and whether the migration creates the table.
   */
  tablesWithRecords(): { name: string; records: R; created: boolean }[] {
    return this.held.flatMap(({ table, records }) =>
      table === null ? [] : [{ name: table.name, records, created: table.created }],
    )
  }

  /**
   * Returns every table that the migration creates under the original name of a table that exists under another name.
   *
   * @returns The present name of each new table, and the records of the table whose original name it has.
   */
  replacements(): { name: string; records: R }[] {
    return this.held.flatMap(({ table, originalName, records }) => {
      const replacement = this.present.get(originalName.toLowerCase())
      if (table === null || replacement?.created !== true || this.hasRecords(replacement)) return []
      return [{ name: replacement.name, records }]
    })
  }

  /**
   * Returns whether the migration can change which table has a given name.
   *
   * @param name - The name, in any letter case.
   * @returns `true` when a step of the migration refers to the name.
   */
  covers(name: string): boolean {
    return this.mentioned.has(name.toLowerCase())
  }

  /**
   * Returns a function that forgets every step from this call on, for a migration that rolls back to a savepoint.
   *
   * @param saveRecords - Returns the function that restores the records of one table.
   * @returns The function that restores the tables and the records of each one.
   */
  restorePoint(saveRecords: (records: R) => () => void): () => void {
    const present = [...this.present.values()].map(table => ({
      table,
      name: table.name,
      columnRenames: [...table.columnRenames],
    }))
    const mentioned = [...this.mentioned]
    const held = this.held.map(entry => ({ entry, lastName: entry.lastName, table: entry.table }))
    const restoreRecords = this.held.map(entry => saveRecords(entry.records))
    return () => {
      for (const restore of restoreRecords) restore()
      this.present.clear()
      for (const { table, name, columnRenames } of present) {
        table.name = name
        table.columnRenames.splice(0, table.columnRenames.length, ...columnRenames)
        this.present.set(name.toLowerCase(), table)
      }
      this.mentioned.clear()
      for (const name of mentioned) this.mentioned.add(name)
      this.held = held.map(({ entry, lastName, table }) => Object.assign(entry, { lastName, table }))
    }
  }

  private hasRecords(table: TrackedTable): boolean {
    return this.held.some(entry => entry.table === table)
  }

  private place(table: TrackedTable): void {
    this.present.set(table.name.toLowerCase(), table)
    this.mentioned.add(table.name.toLowerCase())
  }

  private async tableAt(name: string, creates = false): Promise<TrackedTable | undefined> {
    const key = name.toLowerCase()
    const known = this.present.get(key)
    if (known !== undefined) return known
    const vacated = this.mentioned.has(key)
    if (vacated && !creates) return undefined
    const table = { name, created: creates && (vacated || !this.existing.has(key)), columnRenames: [] }
    const records = vacated ? null : await this.access.find(name)
    this.place(table)
    if (records !== null) this.held.push({ records, originalName: name, lastName: name, table })
    return table
  }

  private async moveFromDroppedTables(): Promise<void> {
    for (const name of ['originalName', 'lastName'] as const) {
      for (const entry of this.held) {
        const table = entry.table === null ? this.present.get(entry[name].toLowerCase()) : undefined
        if (table === undefined || this.hasRecords(table)) continue
        entry.table = table
        for (const [from, to] of table.columnRenames) await this.access.renameColumn?.(entry.records, from, to)
      }
    }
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
