import type { SQLiteConnection } from '../../driver/types.js'
import {
  insertVersionedColumn,
  insertVersionedTable,
  insertVersionNode,
  selectVersionedColumnId,
  selectVersionedColumns,
  selectVersionedTableId,
  selectVersionNodeId,
  selectVersionNodeName,
} from '../../system-catalog/index.js'

/**
 * Holds the ID of one table and the IDs of its columns, which the row versions store in place of the names.
 *
 * @internal
 */
export interface VersionedTable {
  readonly id: number
  readonly columnIds: Map<string, number>
}

/**
 * Holds every recorded column of one table.
 *
 * @internal
 */
export interface VersionedColumns {
  /** The stored names of the columns, in the order of their IDs and in a new list after each change. */
  names: readonly string[]
  readonly byId: Map<number, string>
  /** The highest ID among the columns, or 0 without columns. */
  lastId: number
}

/**
 * Remembers, for one transaction, the IDs that the row versions store for tables, columns, and nodes.
 *
 * @internal
 */
export class VersionNameCache {
  private readonly tables = new Map<string, VersionedTable>()
  private readonly columns = new Map<number, VersionedColumns>()
  private readonly nodes = new Map<string, number>()
  private readonly nodeNames = new Map<number, string>()

  constructor(private readonly conn: SQLiteConnection) {}

  /**
   * Returns a table that has versions.
   *
   * @param name - The stored name of the table.
   * @returns The table, or `null` when the database holds no versions for it.
   */
  async table(name: string): Promise<VersionedTable | null> {
    const known = this.tables.get(name)
    if (known) return known
    const id = await selectVersionedTableId(this.conn, name)
    return id === null ? null : this.remember(name, { id, columnIds: new Map() })
  }

  /**
   * Returns a table, and records it first when it has no versions yet.
   *
   * @param name - The stored name of the table.
   * @returns The table.
   */
  async ensureTable(name: string): Promise<VersionedTable> {
    const known = await this.table(name)
    if (known) return known
    const id = await insertVersionedTable(this.conn, name)
    this.columns.set(id, { names: [], byId: new Map(), lastId: 0 })
    return this.remember(name, { id, columnIds: new Map() })
  }

  /**
   * Returns every recorded column of a table.
   *
   * @param table - The table.
   * @returns The columns, to which {@link VersionNameCache.ensureColumn} adds each column that it records.
   */
  async everyColumn(table: VersionedTable): Promise<VersionedColumns> {
    const known = this.columns.get(table.id)
    if (known) return known
    const recorded = await selectVersionedColumns(this.conn, table.id)
    for (const { id, name } of recorded) table.columnIds.set(name, id)
    const columns: VersionedColumns = {
      names: recorded.map(({ name }) => name),
      byId: new Map(recorded.map(({ id, name }) => [id, name])),
      lastId: recorded.at(-1)?.id ?? 0,
    }
    this.columns.set(table.id, columns)
    return columns
  }

  /**
   * Returns the ID of a column, and records the column first when it is new.
   *
   * @param table - The column's table.
   * @param column - The stored name of the column.
   * @returns The ID.
   */
  async ensureColumn(table: VersionedTable, column: string): Promise<number> {
    const known = table.columnIds.get(column)
    if (known !== undefined) return known
    const columns = this.columns.get(table.id)
    const recorded = columns ? null : await selectVersionedColumnId(this.conn, table.id, column)
    const id = recorded ?? (await insertVersionedColumn(this.conn, table.id, column))
    table.columnIds.set(column, id)
    if (columns) {
      columns.names = [...columns.names, column]
      columns.byId.set(id, column)
      columns.lastId = id
    }
    return id
  }

  /**
   * Returns the ID of a node, and records the node first when it is new.
   *
   * @param nodeId - The ID of the replication node or the device.
   * @returns The ID that the row versions store.
   */
  async ensureNode(nodeId: string): Promise<number> {
    const known = this.nodes.get(nodeId)
    if (known !== undefined) return known
    const id = (await selectVersionNodeId(this.conn, nodeId)) ?? (await insertVersionNode(this.conn, nodeId))
    this.nodes.set(nodeId, id)
    this.nodeNames.set(id, nodeId)
    return id
  }

  /**
   * Returns the node ID behind an ID that the row versions store.
   *
   * @param id - The ID that the row versions store.
   * @returns The ID of the replication node or the device, or an empty text for the ID of a column without a version.
   */
  async nodeName(id: number): Promise<string> {
    const known = this.nodeNames.get(id)
    if (known !== undefined) return known
    const name = await selectVersionNodeName(this.conn, id)
    this.nodeNames.set(id, name)
    return name
  }

  /** Forgets every ID, because the caller has changed the names in the database. */
  clear(): void {
    this.tables.clear()
    this.columns.clear()
    this.nodes.clear()
    this.nodeNames.clear()
  }

  private remember(name: string, table: VersionedTable): VersionedTable {
    this.tables.set(name, table)
    return table
  }
}
