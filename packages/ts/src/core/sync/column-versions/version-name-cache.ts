import type { SQLiteConnection } from '../../driver/types.js'
import {
  insertVersionedColumn,
  insertVersionedTable,
  insertVersionNode,
  selectVersionedColumns,
  selectVersionedTableId,
  selectVersionNodeId,
} from '../../system-catalog/index.js'

/**
 * Holds the ID of one table and the IDs of its columns, which the row versions store in place of the names.
 *
 * @internal
 */
export interface VersionedTable {
  readonly id: number
  readonly columnIds: Map<string, number>
  readonly columnNames: Map<number, string>
}

/**
 * Remembers, for one transaction, the IDs that the row versions store for tables, columns, and nodes.
 *
 * @internal
 */
export class VersionNameCache {
  private readonly tables = new Map<string, VersionedTable>()
  private readonly nodes = new Map<string, number>()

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
    if (id === null) return null
    const columns = await selectVersionedColumns(this.conn, id)
    return this.remember(name, {
      id,
      columnIds: new Map(columns.map(column => [column.name, column.id])),
      columnNames: new Map(columns.map(column => [column.id, column.name])),
    })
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
    return this.remember(name, { id, columnIds: new Map(), columnNames: new Map() })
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
    const id = await insertVersionedColumn(this.conn, table.id, column)
    table.columnIds.set(column, id)
    table.columnNames.set(id, column)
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
    return id
  }

  /** Forgets every ID, because the caller has changed the names in the database. */
  clear(): void {
    this.tables.clear()
    this.nodes.clear()
  }

  private remember(name: string, table: VersionedTable): VersionedTable {
    this.tables.set(name, table)
    return table
  }
}
